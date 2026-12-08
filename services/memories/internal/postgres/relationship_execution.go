package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

type relationAttempt struct {
	id, decision, code string
	placements         []relationPlacement
}

// Execute resumes a retained command without taking a new authorization
// decision after COMMIT. It is also the worker's entry point after a crash.
func (r *RoutedRelations) Execute(ctx context.Context, actor, id string) (memory.Mutation, error) {
	out, err := r.execute(ctx, actor, id)
	if err != nil {
		return memory.Mutation{}, routedRelationError(err)
	}
	return out.response(true)
}

func (r *RoutedRelations) execute(ctx context.Context, actor, id string) (ownedOutcome, error) {
	if !canonicalID(actor) || !canonicalID(id) {
		return ownedOutcome{}, fault.New("invalid_request")
	}
	attemptCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	w, a, err := r.claim(attemptCtx, actor, id)
	if err != nil {
		return ownedOutcome{}, err
	}
	if w.state != "ACCEPTED" {
		return w.outcome, nil
	}
	attemptCtx = correlation.With(attemptCtx, w.correlation)
	out, err := r.drive(attemptCtx, w, a)
	if err != nil {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		_ = r.owner(cleanup, actor, func(ctx context.Context, s *Store) error {
			_, releaseErr := s.Pool.Exec(ctx, `UPDATE app.relationship_commands SET lease_token=NULL,lease_until=NULL,
                available_at=greatest(available_at,clock_timestamp()+interval '1 second')
                WHERE actor_id=$1 AND id=$2 AND state='ACCEPTED' AND lease_token=$3`, actor, id, w.lease)
			return releaseErr
		})
	}
	return out, err
}

func (r *RoutedRelations) claim(ctx context.Context, actor, id string) (w relationCommand, a relationAttempt, err error) {
	err = r.owner(ctx, actor, func(ctx context.Context, s *Store) error {
		var err error
		w, err = readRelation(ctx, s, actor, id, "", nil, true)
		if err != nil || w.state != "ACCEPTED" {
			return err
		}
		var available bool
		if err = s.Pool.QueryRow(ctx, `SELECT available_at<=clock_timestamp() AND
            (lease_until IS NULL OR lease_until<clock_timestamp()) FROM app.relationship_commands WHERE id=$1`, id).Scan(&available); err != nil {
			return err
		}
		if !available {
			return shards.ErrBusy
		}
		current, err := r.placements(w)
		if err != nil {
			return err
		}
		if w.attempt != "" {
			a, err = readRelationAttempt(ctx, s, w)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(current, a.placements) {
				return fault.New("dependency_unavailable")
			}
			if a.decision == "PREPARING" {
				// The old lease expired before it saved a decision. Durable
				// ABORT plus each participant's terminal fence excludes it.
				if _, err = s.Pool.Exec(ctx, `UPDATE app.relationship_attempts SET decision='ABORT',decided_at=clock_timestamp()
                    WHERE id=$1 AND decision='PREPARING'`, a.id); err != nil {
					return err
				}
				a.decision = "ABORT"
			}
		} else {
			a = relationAttempt{id: uuid.NewString(), decision: "PREPARING", placements: current}
			raw, _ := json.Marshal(current)
			if _, err = s.Pool.Exec(ctx, `INSERT INTO app.relationship_attempts(id,command_id,placements) VALUES($1,$2,$3)`, a.id, w.id, raw); err != nil {
				return err
			}
			w.attempt = a.id
		}
		w.lease = uuid.NewString()
		_, err = s.Pool.Exec(ctx, `UPDATE app.relationship_commands SET attempt_id=$2,lease_token=$3,
            lease_until=clock_timestamp()+interval '15 seconds' WHERE id=$1`, w.id, a.id, w.lease)
		return err
	})
	return w, a, err
}

func readRelationAttempt(ctx context.Context, s *Store, w relationCommand) (a relationAttempt, err error) {
	var raw []byte
	err = s.Pool.QueryRow(ctx, `SELECT id::text,decision,error_code,placements FROM app.relationship_attempts
        WHERE id=$1 AND command_id=$2 AND finished_at IS NULL`, w.attempt, w.id).Scan(&a.id, &a.decision, &a.code, &raw)
	if err != nil {
		return a, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&a.placements) != nil || len(a.placements) != 2 {
		return a, fault.New("dependency_unavailable")
	}
	if a.code != "" && !permanentOwnerError(fault.New(a.code)) {
		return a, fault.New("dependency_unavailable")
	}
	return a, nil
}

func (r *RoutedRelations) handles(w relationCommand, a relationAttempt) ([]shards.Participant, [][]string, error) {
	groups, err := r.router.Catalog().Groups([]string{w.actor, w.input.Peer})
	if err != nil {
		return nil, nil, err
	}
	participants := make([]shards.Participant, 0, len(groups))
	owners := make([][]string, 0, len(groups))
	for _, group := range groups {
		p, err := r.router.Participant(a.id, group.Owners, [32]byte(w.binding))
		if err != nil {
			return nil, nil, err
		}
		participants = append(participants, p)
		owners = append(owners, group.Owners)
	}
	return participants, owners, nil
}

func (r *RoutedRelations) decide(ctx context.Context, w relationCommand, a *relationAttempt, decision string, cause error) error {
	code := ""
	if cause != nil && permanentOwnerError(cause) {
		code = fault.Code(cause)
	}
	err := r.owner(ctx, w.actor, func(ctx context.Context, s *Store) error {
		tag, err := s.Pool.Exec(ctx, `UPDATE app.relationship_attempts a SET decision=$4,error_code=$5,decided_at=clock_timestamp()
            FROM app.relationship_commands c WHERE a.id=$1 AND a.command_id=c.id AND c.id=$2 AND c.attempt_id=a.id
                AND c.state='ACCEPTED' AND c.lease_token=$3 AND c.lease_until>clock_timestamp() AND a.decision='PREPARING'`,
			a.id, w.id, w.lease, decision, code)
		if err == nil && tag.RowsAffected() != 1 {
			return fault.New("dependency_unavailable")
		}
		return err
	})
	if err == nil {
		a.decision, a.code = decision, code
	}
	return err
}

func (r *RoutedRelations) drive(ctx context.Context, w relationCommand, a relationAttempt) (ownedOutcome, error) {
	participants, owners, err := r.handles(w, a)
	if err != nil {
		return ownedOutcome{}, err
	}
	var preparationErr error
	if a.decision == "PREPARING" {
		var snapshot access.Snapshot
		snapshot, preparationErr = r.access.PrepareOwners(ctx, w.actor, []string{w.input.Peer})
		if preparationErr == nil {
			var active []string
			active, preparationErr = requestOwners(snapshot, []string{w.actor, w.input.Peer})
			if preparationErr == nil && len(active) != 2 {
				preparationErr = fault.New("resource_not_found")
			}
		}
		if preparationErr == nil {
			for i, p := range participants {
				_, preparationErr = r.router.Prepare(ctx, p, func(ctx context.Context, tx pgx.Tx) error {
					s := &Store{Pool: tx, Epoch: w.epoch}
					return s.WithRequest(ctx, snapshot, func(s *Store) error { return applyRelation(ctx, s, w, owners[i]) })
				})
				if preparationErr != nil {
					preparationErr = routedRelationError(preparationErr)
					break
				}
			}
		}
		decision := "COMMIT"
		decisionCtx := ctx
		if preparationErr != nil {
			decision = "ABORT"
			var cancel context.CancelFunc
			decisionCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
		}
		if err = r.decide(decisionCtx, w, &a, decision, preparationErr); err != nil {
			return ownedOutcome{}, err
		}
	}
	decision := shards.CommitPrepared
	if a.decision == "ABORT" {
		decision = shards.AbortPrepared
	}
	for _, p := range participants {
		if _, err = r.router.FinishPrepared(ctx, p, decision); err != nil {
			return ownedOutcome{}, err
		}
	}
	return r.finish(ctx, w, a, preparationErr)
}

func (r *RoutedRelations) finish(ctx context.Context, w relationCommand, a relationAttempt, preparationErr error) (out ownedOutcome, err error) {
	retry := false
	err = r.owner(ctx, w.actor, func(ctx context.Context, s *Store) error {
		current, err := readRelation(ctx, s, w.actor, w.id, "", nil, true)
		if err != nil {
			return err
		}
		if current.state != "ACCEPTED" {
			out = current.outcome
			return nil
		}
		var held bool
		if err = s.Pool.QueryRow(ctx, `SELECT coalesce(lease_token=$2 AND lease_until>clock_timestamp() AND attempt_id=$3,false)
            FROM app.relationship_commands WHERE id=$1`, w.id, w.lease, a.id).Scan(&held); err != nil {
			return err
		}
		if !held {
			return fault.New("dependency_unavailable")
		}
		tag, err := s.Pool.Exec(ctx, `UPDATE app.relationship_attempts SET finished_at=clock_timestamp()
            WHERE id=$1 AND command_id=$2 AND decision=$3 AND finished_at IS NULL`, a.id, w.id, a.decision)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("dependency_unavailable")
		}
		if a.decision == "ABORT" && a.code == "" {
			retry = true
			delay := min(300, 1<<min(w.retries+1, 9))
			_, err = s.Pool.Exec(ctx, `UPDATE app.relationship_commands SET attempt_id=NULL,retry_count=retry_count+1,
                lease_token=NULL,lease_until=NULL,available_at=clock_timestamp()+$2*interval '1 second' WHERE id=$1`, w.id, delay)
			return err
		}
		state := "SUCCEEDED"
		if a.decision == "ABORT" {
			state = "FAILED"
			out = failedOwnerOutcome(fault.New(a.code))
		} else {
			result := memory.Mutation{ID: w.resource, Status: 204}
			switch w.input.Action {
			case "REQUEST":
				result.Status = 201
			case "ACCEPT":
				result.Status = 200
			case "BLOCK", "UNFRIEND":
				// Only now are both local copies committed. An operation poll
				// can never report effective privacy before the peer is done.
				tx, ok := s.Pool.(pgx.Tx)
				if !ok {
					return fault.New("dependency_unavailable")
				}
				result.OperationID, err = privacyIntent(ctx, tx, r.keys, w.actor, "PERSON_"+w.input.Action, map[string]string{"peer_id": w.input.Peer})
				if err != nil {
					return err
				}
				result.Status = 202
			}
			out = successfulOwnerOutcome(result)
		}
		raw, _ := json.Marshal(out)
		receipt := relationReceipt(w, out)
		_, err = s.Pool.Exec(ctx, `UPDATE app.relationship_commands SET state=$2,outcome=$3,receipt_hash=$4,
            completed_at=clock_timestamp(),lease_token=NULL,lease_until=NULL WHERE id=$1`, w.id, state, raw, receipt[:])
		return err
	})
	if err != nil {
		return out, err
	}
	if retry {
		if preparationErr != nil {
			return out, preparationErr
		}
		return out, fault.New("dependency_unavailable")
	}
	return out, nil
}
