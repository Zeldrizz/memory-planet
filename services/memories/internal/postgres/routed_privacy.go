package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// PrivacyOperation locates a confirmed operation through the caller's retained
// command receipt. Reading this safe status does not restore access to an album.
// A local intent is readable only on its owner's authoritative primary.
func (r *RoutedReads) PrivacyOperation(ctx context.Context, snapshot access.Snapshot, id string) (map[string]any, error) {
	if !canonicalID(id) {
		return nil, fault.New("invalid_request")
	}
	if _, err := requestOwners(snapshot, []string{snapshot.Actor}); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var owner, state string
	err := r.withOwners(ctx, snapshot, []string{snapshot.Actor}, func(s *Store) error {
		var err error
		owner, err = operationOwner(ctx, s, snapshot.Actor, id)
		if err != nil {
			return err
		}
		if owner == snapshot.Actor {
			state, err = ownedOperationState(ctx, s.Pool, owner, id)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if owner != snapshot.Actor {
		// The author transaction has committed before another primary is used.
		err = r.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			var err error
			state, err = ownedOperationState(ctx, tx, owner, id)
			return err
		})
		if err != nil {
			return nil, routedError(err)
		}
	}
	return privacyOperationView(id, state), nil
}

func operationOwner(ctx context.Context, s *Store, actor, operation string) (string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT ON (command.target_id) command.id::text
        FROM app.owner_commands command
        WHERE command.actor_id=$1 AND command.state='SUCCEEDED'
            AND command.outcome #>> '{result,operation_id}' IS NOT NULL
            AND command.outcome #>> '{result,operation_id}'=$2
        ORDER BY command.target_id,command.id LIMIT 2`, actor, operation)
	if err != nil {
		return "", err
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return "", err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", err
	}
	if len(ids) == 0 {
		// No fan-out: an unmapped operation can only be the caller's own intent.
		return actor, nil
	}
	if len(ids) != 1 {
		// The limit detects conflicting targets; it never truncates a valid list.
		return "", fault.New("dependency_unavailable")
	}
	w, err := scanOwnerWorkflow(s.Pool.QueryRow(ctx, ownerWorkflowSelect+`
        WHERE actor_id=$1 AND id=$2 AND state='SUCCEEDED'`, actor, ids[0]), s.Epoch)
	if err != nil {
		// A broken retained proof is a server-side failure, not a conflict
		// the caller can fix by changing the requested operation ID.
		return "", fault.Wrap("dependency_unavailable", err)
	}
	if w.outcome.Result.OperationID != operation || w.outcome.Code != "" {
		return "", fault.New("dependency_unavailable")
	}
	return w.target, nil
}

func ownedOperationState(ctx context.Context, db Database, owner, id string) (string, error) {
	var state string
	err := db.QueryRow(ctx, `SELECT state FROM app.privacy_intents WHERE owner_id=$1 AND id=$2`, owner, id).Scan(&state)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", fault.New("resource_not_found")
		}
		return "", err
	}
	return state, nil
}
