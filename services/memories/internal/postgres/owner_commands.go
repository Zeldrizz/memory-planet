package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type RoutedCommands struct {
	router  *shards.Router
	reads   *RoutedReads
	access  access.Service
	keys    security.Keyring
	windows []shards.BucketWindow
	cursor  atomic.Uint64
}

type ownerCommandWorkflow struct {
	correlation                                        string
	id, actor, target, scope, epoch, state, keyID      string
	keyHash, requestHash, payloadHash, binding, sealed []byte
	outcome                                            ownedOutcome
	receiptHash                                        []byte
}

func NewRoutedCommands(router *shards.Router, source access.Service, keys security.Keyring) (*RoutedCommands, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if source.Directory == nil {
		return nil, errors.New("fresh Identity authority required")
	}
	if _, err = keys.Key(keys.Current); err != nil {
		return nil, err
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil {
		return nil, err
	}
	return &RoutedCommands{router: router, reads: reads, access: source, keys: keys, windows: windows}, nil
}

func (r *RoutedCommands) owner(ctx context.Context, owner string, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return fn(ctx, &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()})
	}))
}

func ownerBinding(w ownerCommandWorkflow) [32]byte {
	raw, _ := json.Marshal([]any{"memoryplanet/owner-command/v1", w.actor, w.target, w.scope, w.keyHash, w.requestHash, w.payloadHash, w.epoch})
	return sha256.Sum256(raw)
}
func ownerPayloadPurpose(w ownerCommandWorkflow) string {
	raw, _ := json.Marshal([]any{"memoryplanet/owner-command-payload/v1", w.id, w.actor, w.target, w.epoch, w.payloadHash})
	return string(raw)
}
func ownerReceiptHash(w ownerCommandWorkflow, outcome ownedOutcome) [32]byte {
	raw, _ := json.Marshal([]any{"memoryplanet/owner-command-receipt/v1", w.id, w.actor, w.target, w.binding, w.epoch, outcome})
	return sha256.Sum256(raw)
}

func (r *RoutedCommands) mutate(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command, data ownerCommandData) (memory.Mutation, error) {
	if !validPublicOwnerCommand(c) || c.Actor != snapshot.Actor || !canonicalID(owner) {
		return memory.Mutation{}, fault.New("invalid_request")
	}
	if err := data.validate(c.Scope); err != nil {
		return memory.Mutation{}, err
	}
	owners, err := requestOwners(snapshot, data.participants(c.Actor, owner))
	if err != nil {
		return memory.Mutation{}, err
	}
	if !slices.Contains(owners, owner) {
		return memory.Mutation{}, fault.New("resource_not_found")
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return memory.Mutation{}, err
	}
	payloadHash := sha256.Sum256(raw)
	keyHash := sha256.Sum256([]byte(c.Key))
	candidate := ownerCommandWorkflow{actor: c.Actor, target: owner, scope: c.Scope, epoch: r.router.Catalog().Epoch(), keyHash: keyHash[:], requestHash: bytes.Clone(c.Hash), payloadHash: payloadHash[:]}
	binding := ownerBinding(candidate)
	candidate.binding = binding[:]
	var w ownerCommandWorkflow
	replayed := false
	err = r.reads.withOwners(ctx, snapshot, []string{c.Actor}, func(s *Store) error {
		var err error
		w, replayed, err = r.accept(ctx, s, candidate, raw)
		return err
	})
	if err != nil {
		return memory.Mutation{}, err
	}
	outcome, err := r.executeWorkflow(ctx, w, &snapshot)
	if err != nil {
		return memory.Mutation{}, err
	}
	return outcome.response(replayed)
}

func (r *RoutedCommands) accept(ctx context.Context, s *Store, w ownerCommandWorkflow, raw []byte) (ownerCommandWorkflow, bool, error) {
	// The unique actor/scope/key tuple is the cross-owner serialization point.
	// An advisory transaction lock avoids inserting and retaining ciphertext on replays.
	if _, err := s.Pool.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, w.actor+"/"+w.scope+"/"+security.HexHash(w.keyHash)); err != nil {
		return ownerCommandWorkflow{}, false, err
	}
	existing, err := readOwnerWorkflow(ctx, s, w.actor, "", w.scope, w.keyHash)
	if err == nil {
		if existing.epoch != w.epoch {
			return ownerCommandWorkflow{}, false, fault.New("dependency_unavailable")
		}
		if !bytes.Equal(existing.binding, w.binding) {
			return ownerCommandWorkflow{}, false, fault.New("idempotency_conflict")
		}
		return existing, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return ownerCommandWorkflow{}, false, err
	}
	w.id, w.state, w.keyID = uuid.NewString(), "ACCEPTED", r.keys.Current
	w.sealed, err = r.keys.Seal(raw, ownerPayloadPurpose(w))
	if err != nil {
		return ownerCommandWorkflow{}, false, err
	}
	err = s.Pool.QueryRow(ctx, `INSERT INTO app.owner_commands(id,actor_id,target_id,route_scope,key_hash,request_hash,payload_hash,binding_hash,recovery_epoch,payload_encrypted,payload_key_id)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING correlation_id::text`, w.id, w.actor, w.target, w.scope, w.keyHash, w.requestHash, w.payloadHash, w.binding, w.epoch, w.sealed, w.keyID).Scan(&w.correlation)
	return w, false, err
}

const ownerWorkflowSelect = `SELECT id::text,actor_id::text,target_id::text,route_scope,key_hash,request_hash,payload_hash,binding_hash,
    recovery_epoch::text,state,coalesce(payload_key_id,''),payload_encrypted,outcome,receipt_hash,correlation_id::text
    FROM app.owner_commands `

func readOwnerWorkflow(ctx context.Context, s *Store, actor, id, scope string, key []byte) (ownerCommandWorkflow, error) {
	return scanOwnerWorkflow(s.Pool.QueryRow(ctx, ownerWorkflowSelect+`
        WHERE actor_id=$1 AND (($2<>'' AND id=NULLIF($2,'')::uuid) OR ($2='' AND route_scope=$3 AND key_hash=$4))
        FOR UPDATE`, actor, id, scope, key), s.Epoch)
}

// Terminal receipts are immutable. Read-only callers validate the same binding
// and receipt without taking the execution path's exclusive row lock.
func scanOwnerWorkflow(row pgx.Row, epoch string) (ownerCommandWorkflow, error) {
	var w ownerCommandWorkflow
	var outcome []byte
	err := row.Scan(&w.id, &w.actor, &w.target, &w.scope, &w.keyHash, &w.requestHash, &w.payloadHash,
		&w.binding, &w.epoch, &w.state, &w.keyID, &w.sealed, &outcome, &w.receiptHash, &w.correlation)
	if err != nil {
		return ownerCommandWorkflow{}, err
	}
	expected := ownerBinding(w)
	if !bytes.Equal(expected[:], w.binding) {
		return ownerCommandWorkflow{}, fault.New("state_conflict")
	}
	if w.epoch != epoch {
		return ownerCommandWorkflow{}, fault.New("dependency_unavailable")
	}
	if w.state != "ACCEPTED" {
		if json.Unmarshal(outcome, &w.outcome) != nil || !w.outcome.valid() || (w.state == "FAILED") != (w.outcome.Code != "") {
			return ownerCommandWorkflow{}, fault.New("state_conflict")
		}
		digest := ownerReceiptHash(w, w.outcome)
		if !bytes.Equal(digest[:], w.receiptHash) {
			return ownerCommandWorkflow{}, fault.New("state_conflict")
		}
	}
	return w, nil
}

// Execute reloads accepted work, so a restarted worker never needs a client's
// plaintext payload, session cookie or captured function closure.
func (r *RoutedCommands) Execute(ctx context.Context, actor, id string) error {
	if !canonicalID(actor) || !canonicalID(id) {
		return fault.New("invalid_request")
	}
	var w ownerCommandWorkflow
	if err := r.owner(ctx, actor, func(ctx context.Context, s *Store) error {
		var err error
		w, err = readOwnerWorkflow(ctx, s, actor, id, "", nil)
		return err
	}); err != nil {
		return err
	}
	_, err := r.executeWorkflow(ctx, w, nil)
	return err
}

func (r *RoutedCommands) executeWorkflow(ctx context.Context, w ownerCommandWorkflow, snapshot *access.Snapshot) (ownedOutcome, error) {
	ctx = correlation.With(ctx, w.correlation)
	if w.state != "ACCEPTED" {
		return w.outcome, nil
	}
	var outcome ownedOutcome
	found := false
	// A prior successful effect wins even if permissions changed before its ACK.
	if err := r.owner(ctx, w.target, func(ctx context.Context, s *Store) error {
		var err error
		outcome, found, err = readOwnerReceipt(ctx, s, w)
		return err
	}); err != nil {
		return ownedOutcome{}, err
	}
	if !found {
		raw, err := r.keys.Open(w.keyID, w.sealed, ownerPayloadPurpose(w))
		if err != nil || !bytes.Equal(security.Hash(string(raw)), w.payloadHash) {
			return ownedOutcome{}, fault.New("state_conflict")
		}
		var data ownerCommandData
		if decodeOwnerJSON(raw, &data) != nil || data.validate(w.scope) != nil {
			return ownedOutcome{}, fault.New("state_conflict")
		}
		var prepared access.Snapshot
		var accessErr error
		if snapshot != nil {
			prepared = *snapshot
		} else {
			prepared, accessErr = r.access.PrepareOwners(ctx, w.actor, data.participants(w.actor, w.target))
		}
		if accessErr != nil && !permanentOwnerError(accessErr) {
			return ownedOutcome{}, accessErr
		}
		err = r.owner(ctx, w.target, func(ctx context.Context, s *Store) error {
			if _, err := s.Pool.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "memoryplanet/owner-command/"+w.id); err != nil {
				return err
			}
			var err error
			outcome, found, err = readOwnerReceipt(ctx, s, w)
			if err != nil || found {
				return err
			}
			if accessErr != nil {
				outcome = failedOwnerOutcome(accessErr)
			} else {
				owners, permissionErr := requestOwners(prepared, data.participants(w.actor, w.target))
				if permissionErr == nil && !slices.Contains(owners, w.target) {
					permissionErr = fault.New("resource_not_found")
				}
				if permissionErr == nil {
					permissionErr = s.WithRequest(ctx, selectedOwnerSnapshot(prepared, data.participants(w.actor, w.target)), func(scoped *Store) error {
						var err error
						outcome, err = applyOwnerData(ctx, scoped, w, data, r.keys)
						return err
					})
				}
				if permissionErr != nil {
					if !permanentOwnerError(permissionErr) {
						return permissionErr
					}
					outcome = failedOwnerOutcome(permissionErr)
				}
			}
			if !outcome.valid() {
				return fault.New("state_conflict")
			}
			encoded, err := json.Marshal(outcome)
			if err != nil {
				return err
			}
			digest := ownerReceiptHash(w, outcome)
			_, err = s.Pool.Exec(ctx, `INSERT INTO app.owner_command_receipts(id,actor_id,target_id,binding_hash,recovery_epoch,outcome,receipt_hash)
                VALUES($1,$2,$3,$4,$5,$6,$7)`, w.id, w.actor, w.target, w.binding, w.epoch, encoded, digest[:])
			return err
		})
		if err != nil {
			return ownedOutcome{}, err
		}
	}
	if err := r.owner(ctx, w.actor, func(ctx context.Context, s *Store) error { return acknowledgeOwnerCommand(ctx, s, w, outcome) }); err != nil {
		return ownedOutcome{}, err
	}
	return outcome, nil
}

func readOwnerReceipt(ctx context.Context, s *Store, w ownerCommandWorkflow) (ownedOutcome, bool, error) {
	var actor, target, epoch string
	var binding, encoded, digest []byte
	err := s.Pool.QueryRow(ctx, `SELECT actor_id::text,target_id::text,recovery_epoch::text,binding_hash,outcome,receipt_hash
        FROM app.owner_command_receipts WHERE id=$1`, w.id).Scan(&actor, &target, &epoch, &binding, &encoded, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return ownedOutcome{}, false, nil
	}
	if err != nil {
		return ownedOutcome{}, false, err
	}
	if epoch != w.epoch || epoch != s.Epoch {
		return ownedOutcome{}, false, fault.New("dependency_unavailable")
	}
	if actor != w.actor || target != w.target || !bytes.Equal(binding, w.binding) {
		return ownedOutcome{}, false, fault.New("idempotency_conflict")
	}
	var out ownedOutcome
	if json.Unmarshal(encoded, &out) != nil || !out.valid() {
		return ownedOutcome{}, false, fault.New("state_conflict")
	}
	expected := ownerReceiptHash(w, out)
	if !bytes.Equal(digest, expected[:]) {
		return ownedOutcome{}, false, fault.New("state_conflict")
	}
	return out, true, nil
}

func acknowledgeOwnerCommand(ctx context.Context, s *Store, w ownerCommandWorkflow, outcome ownedOutcome) error {
	previous, err := readOwnerWorkflow(ctx, s, w.actor, w.id, "", nil)
	if err != nil {
		return err
	}
	digest := ownerReceiptHash(w, outcome)
	if !bytes.Equal(previous.binding, w.binding) {
		return fault.New("idempotency_conflict")
	}
	if previous.state != "ACCEPTED" {
		if !bytes.Equal(previous.receiptHash, digest[:]) {
			return fault.New("state_conflict")
		}
		return nil
	}
	encoded, err := json.Marshal(outcome)
	if err != nil {
		return err
	}
	state := "SUCCEEDED"
	if outcome.Code != "" {
		state = "FAILED"
	}
	_, err = s.Pool.Exec(ctx, `UPDATE app.owner_commands SET state=$3,outcome=$4,receipt_hash=$5,completed_at=now(),
        payload_encrypted=NULL,payload_key_id=NULL,lease_token=NULL,lease_until=NULL WHERE id=$1 AND actor_id=$2`, w.id, w.actor, state, encoded, digest[:])
	return err
}
