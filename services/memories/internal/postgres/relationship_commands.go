package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

// RoutedRelations coordinates the two authoritative copies of a relationship.
// A public command and each of its 2PC attempts have distinct durable identities.
type RoutedRelations struct {
	*commandRuntime
}

type relationInput struct {
	Action   string `json:"action"`
	Peer     string `json:"peer,omitempty"`
	Resource string `json:"resource,omitempty"`
	Version  int64  `json:"version,omitempty"`
}

type relationCommand struct {
	created                                                               time.Time
	id, actor, scope, resource, epoch, correlation, state, attempt, lease string
	keyHash, requestHash, binding, receipt                                []byte
	input                                                                 relationInput
	outcome                                                               ownedOutcome
	retries                                                               int
}

func NewRoutedRelations(router *shards.Router, source access.Service, keys security.Keyring) (*RoutedRelations, error) {
	runtime, err := newCommandRuntime(router, source, keys)
	if err != nil {
		return nil, err
	}
	return &RoutedRelations{commandRuntime: runtime}, nil
}

func (r *RoutedRelations) FriendRequest(ctx context.Context, snapshot access.Snapshot, c memory.Command, peer string) (memory.Mutation, error) {
	return r.mutate(ctx, snapshot, c, relationInput{Action: "REQUEST", Peer: peer})
}
func (r *RoutedRelations) RequestAction(ctx context.Context, snapshot access.Snapshot, c memory.Command, id string, version int64, accept bool) (memory.Mutation, error) {
	action := "CANCEL"
	if accept {
		action = "ACCEPT"
	}
	return r.mutate(ctx, snapshot, c, relationInput{Action: action, Resource: id, Version: version})
}
func (r *RoutedRelations) RestrictPerson(ctx context.Context, snapshot access.Snapshot, c memory.Command, peer, action string) (memory.Mutation, error) {
	actions := map[string]string{"block": "BLOCK", "unblock": "UNBLOCK", "unfriend": "UNFRIEND"}
	return r.mutate(ctx, snapshot, c, relationInput{Action: actions[action], Peer: peer})
}

func (d relationInput) validate(scope string, resolved bool) error {
	expected := ""
	switch d.Action {
	case "REQUEST":
		expected = "POST /api/v1/friend-requests"
	case "ACCEPT":
		expected = "POST /api/v1/friend-requests/" + d.Resource + "/accept"
	case "CANCEL":
		expected = "DELETE /api/v1/friend-requests/" + d.Resource
	case "BLOCK":
		expected = "PUT /api/v1/me/blocks/" + d.Peer
	case "UNBLOCK":
		expected = "DELETE /api/v1/me/blocks/" + d.Peer
	case "UNFRIEND":
		expected = "DELETE /api/v1/friends/" + d.Peer
	default:
		return fault.New("invalid_request")
	}
	byID := d.Action == "ACCEPT" || d.Action == "CANCEL"
	if scope != expected || (byID && (!canonicalID(d.Resource) || d.Version < 1)) ||
		(!byID && (d.Resource != "" || d.Version != 0)) ||
		((resolved || !byID) && !canonicalID(d.Peer)) || (!resolved && byID && d.Peer != "") {
		return fault.New("invalid_request")
	}
	return nil
}

func relationBinding(w relationCommand) [32]byte {
	raw, _ := json.Marshal([]any{"memoryplanet/relationship-command/v1", w.actor, w.scope, w.keyHash, w.requestHash, w.input, w.resource, w.epoch, w.created})
	return sha256.Sum256(raw)
}
func relationReceipt(w relationCommand, out ownedOutcome) [32]byte {
	raw, _ := json.Marshal([]any{"memoryplanet/relationship-result/v1", w.id, w.binding, out})
	return sha256.Sum256(raw)
}

func (r *RoutedRelations) mutate(ctx context.Context, snapshot access.Snapshot, c memory.Command, input relationInput) (memory.Mutation, error) {
	if !validPublicOwnerCommand(c) || snapshot.Actor != c.Actor {
		return memory.Mutation{}, fault.New("invalid_request")
	}
	if err := input.validate(c.Scope, false); err != nil {
		return memory.Mutation{}, err
	}
	if input.Peer == c.Actor {
		return memory.Mutation{}, fault.New("operation_not_allowed")
	}
	if _, err := requestOwners(snapshot, []string{c.Actor}); err != nil {
		return memory.Mutation{}, err
	}
	var w relationCommand
	var previous memory.Mutation
	var historical, replay bool
	key := security.Hash(c.Key)
	err := r.reads.withOwners(ctx, snapshot, []string{c.Actor}, func(s *Store) error {
		var err error
		previous, historical, err = readLegacyCommand(ctx, s.Pool, c.Actor, c, key)
		if err != nil || historical {
			return err
		}
		if _, err := s.Pool.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, c.Actor+"/"+c.Scope+"/"+security.HexHash(key)); err != nil {
			return err
		}
		w, err = readRelation(ctx, s, c.Actor, "", c.Scope, key, true)
		if err == nil {
			candidate := input
			// Accept/cancel obtain the peer from the retained binding when a
			// successful cancellation has already removed the friendship row.
			if candidate.Peer == "" {
				candidate.Peer = w.input.Peer
			}
			if !bytes.Equal(c.Hash, w.requestHash) || candidate != w.input {
				return fault.New("idempotency_conflict")
			}
			replay = true
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if input.Peer == "" {
			if err = s.Pool.QueryRow(ctx, `SELECT CASE WHEN user_low_id=$1 THEN user_high_id ELSE user_low_id END::text
                FROM app.friendships WHERE id=$2 AND $1 IN(user_low_id,user_high_id)`, c.Actor, input.Resource).Scan(&input.Peer); err != nil {
				return err
			}
		}
		if err = input.validate(c.Scope, true); err != nil {
			return err
		}
		w = relationCommand{id: uuid.NewString(), actor: c.Actor, scope: c.Scope, resource: input.Resource, epoch: r.router.Catalog().Epoch(),
			input: input, keyHash: security.Hash(c.Key), requestHash: bytes.Clone(c.Hash), state: "ACCEPTED", created: time.Now().UTC().Truncate(time.Microsecond)}
		if input.Action == "REQUEST" {
			w.resource = uuid.NewString()
		} else if w.resource == "" {
			w.resource = input.Peer
		}
		digest := relationBinding(w)
		w.binding = digest[:]
		raw, _ := json.Marshal(input)
		return s.Pool.QueryRow(ctx, `INSERT INTO app.relationship_commands(id,actor_id,route_scope,key_hash,request_hash,input,resource_id,binding_hash,recovery_epoch,created_at)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING correlation_id::text`, w.id, w.actor, w.scope, w.keyHash, w.requestHash, raw, w.resource, w.binding, w.epoch, w.created).Scan(&w.correlation)
	})
	if err != nil {
		return memory.Mutation{}, err
	}
	if historical {
		return previous, nil
	}
	if replay && w.state != "ACCEPTED" {
		// The owner-scoped read already validated the binding, final receipt
		// and current fences, and its outer COMMIT has succeeded. Reclaiming
		// an execution lease adds no authority or state to a terminal result.
		return w.outcome.response(true)
	}
	outcome, err := r.execute(ctx, w.actor, w.id)
	if err != nil {
		return memory.Mutation{}, routedRelationError(err)
	}
	return outcome.response(replay)
}

const relationColumns = `id::text,actor_id::text,route_scope,key_hash,request_hash,input,resource_id::text,binding_hash,
    recovery_epoch::text,correlation_id::text,state,coalesce(attempt_id::text,''),coalesce(lease_token::text,''),retry_count,outcome,receipt_hash,created_at`

func readRelation(ctx context.Context, s *Store, actor, id, scope string, key []byte, lock bool) (relationCommand, error) {
	query := `SELECT ` + relationColumns + ` FROM app.relationship_commands
        WHERE actor_id=$1 AND (($2<>'' AND id=NULLIF($2,'')::uuid) OR ($2='' AND route_scope=$3 AND key_hash=$4))`
	if lock {
		query += " FOR UPDATE"
	}
	var w relationCommand
	var input, out []byte
	err := s.Pool.QueryRow(ctx, query, actor, id, scope, key).Scan(&w.id, &w.actor, &w.scope, &w.keyHash, &w.requestHash, &input, &w.resource, &w.binding,
		&w.epoch, &w.correlation, &w.state, &w.attempt, &w.lease, &w.retries, &out, &w.receipt, &w.created)
	if err != nil {
		return w, err
	}
	w.created = w.created.UTC()
	decoder := json.NewDecoder(bytes.NewReader(input))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&w.input) != nil || w.input.validate(w.scope, true) != nil || w.input.Peer == w.actor || w.epoch != s.Epoch || !canonicalID(w.resource) || w.created.IsZero() {
		return w, fault.New("dependency_unavailable")
	}
	digest := relationBinding(w)
	if !bytes.Equal(w.binding, digest[:]) {
		return w, fault.New("dependency_unavailable")
	}
	if w.state != "ACCEPTED" {
		if json.Unmarshal(out, &w.outcome) != nil || !w.outcome.valid() {
			return w, fault.New("dependency_unavailable")
		}
		receipt := relationReceipt(w, w.outcome)
		if !bytes.Equal(w.receipt, receipt[:]) || (w.state == "FAILED") != (w.outcome.Code != "") {
			return w, fault.New("dependency_unavailable")
		}
	}
	return w, nil
}

func routedRelationError(err error) error {
	if errors.Is(err, shards.ErrPreparedConflict) || errors.Is(err, shards.ErrPreparedMissing) || errors.Is(err, shards.ErrPreparedAborted) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return routedError(err)
}

// Placements are retained with each attempt. Recovery refuses a new catalogue
// that moved either owner before this attempt was resolved.
type relationPlacement struct {
	Owner      string `json:"owner"`
	Bucket     int    `json:"bucket"`
	Shard      string `json:"shard"`
	Generation int64  `json:"generation"`
}

func (r *RoutedRelations) placements(w relationCommand) ([]relationPlacement, error) {
	owners := []string{w.actor, w.input.Peer}
	slices.Sort(owners)
	out := make([]relationPlacement, 0, 2)
	for _, owner := range owners {
		route, err := r.router.Catalog().Owner(owner)
		if err != nil {
			return nil, err
		}
		out = append(out, relationPlacement{owner, route.Bucket, route.ShardID, route.Generation})
	}
	return out, nil
}
