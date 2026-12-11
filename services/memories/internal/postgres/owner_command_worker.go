package postgres

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// Once scans a bounded complete queue round for a lead, then
// acquires a lease on the actor's authoritative owner transaction. It performs
// no network RPC while that lead or lease transaction is open.
func (r *RoutedCommands) Once(ctx context.Context) (bool, error) {
	var actor, id string
	found, err := r.scanner.Scan(ctx, func(ctx context.Context, window shards.BucketWindow) (bool, error) {
		err := r.router.WithShard(ctx, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT head.actor_id::text,head.id::text
            FROM runtime.current_buckets('memories',$1,$2,$3,$4) AS active
            CROSS JOIN LATERAL (
                SELECT c.actor_id,c.id,c.available_at FROM app.owner_commands c
                WHERE c.owner_bucket=active.bucket AND c.state='ACCEPTED' AND c.available_at<=now()
                    AND (c.lease_until IS NULL OR c.lease_until<clock_timestamp())
                ORDER BY c.available_at,c.id LIMIT 1
            ) head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, r.router.Catalog().Epoch(), window.Buckets, window.Generations).Scan(&actor, &id)
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	})
	if err == nil && !found {
		return false, nil
	}
	if err != nil {
		return false, &ownerCommandFailure{phase: "queue_scan", cause: routedError(err)}
	}
	token := uuid.NewString()
	claimed := false
	err = r.owner(ctx, actor, func(ctx context.Context, s *Store) error {
		tag, err := s.Pool.Exec(ctx, `WITH candidate AS (
            SELECT id FROM app.owner_commands WHERE actor_id=$1 AND id=$2 AND state='ACCEPTED'
                AND available_at<=now() AND (lease_until IS NULL OR lease_until<clock_timestamp())
            FOR UPDATE SKIP LOCKED
        ) UPDATE app.owner_commands c SET lease_token=$3,lease_until=clock_timestamp()+interval '15 seconds'
            FROM candidate p WHERE c.id=p.id`, actor, id, token)
		claimed = tag.RowsAffected() == 1
		return err
	})
	if err != nil {
		// COMMIT may have persisted the lease even though its acknowledgement
		// was lost. Resolve this exact token without executing business work.
		return false, &ownerCommandFailure{phase: "lease_claim", cause: err, release: r.releaseOwnerLease(ctx, actor, id, token)}
	}
	if !claimed {
		return false, nil
	}
	attempt, stop := context.WithTimeout(ctx, 8*time.Second)
	err = retryOwnerAdmission(attempt, func(call context.Context) error { return r.Execute(call, actor, id) })
	stop()
	if err != nil {
		return true, &ownerCommandFailure{phase: "execute", cause: err, release: r.releaseOwnerLease(ctx, actor, id, token)}
	}
	return true, err
}

// A recovery attempt retains its durable command ID and receipts. Only an
// admission rejection proves that the failing SQL root never started. Retry
// that rejection within the existing execution deadline; never retry an
// uncertain COMMIT, a SQL failure or another dependency error here.
func retryOwnerAdmission(ctx context.Context, execute func(context.Context) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return fault.Wrap("dependency_unavailable", err)
		}
		err := execute(ctx)
		if !shards.IsAdmissionRejected(err) {
			return err
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
}

func (r *RoutedCommands) releaseOwnerLease(ctx context.Context, actor, id, token string) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return retryOwnerLeaseRelease(cleanup, func(call context.Context) error {
		return r.owner(call, actor, func(ctx context.Context, s *Store) error {
			// Wait for a prior uncertain claim COMMIT before testing its token.
			// A predicate-only UPDATE can miss a still-invisible new token and
			// falsely report success while that old transaction finishes later.
			var existing string
			err := s.Pool.QueryRow(ctx, `SELECT id::text FROM app.owner_commands
                WHERE actor_id=$1 AND id=$2 FOR UPDATE`, actor, id).Scan(&existing)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			_, err = s.Pool.Exec(ctx, `UPDATE app.owner_commands SET lease_token=NULL,lease_until=NULL,
                available_at=clock_timestamp()+interval '1 second'
                WHERE actor_id=$1 AND id=$2 AND state='ACCEPTED' AND lease_token=$3`, actor, id, token)
			return err
		})
	})
}

// Only this conditional lease release is retried. The exact token makes an
// uncertain COMMIT safe: a repeated release cannot touch a replacement lease,
// reset a completed command, or repeat its business effect.
func retryOwnerLeaseRelease(ctx context.Context, release func(context.Context) error) error {
	delay := 25 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := release(ctx)
		if err == nil || fault.Code(err) != "dependency_unavailable" {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		delay = min(delay*2, 100*time.Millisecond)
	}
}

func (r *RoutedCommands) Run(ctx context.Context, logger *slog.Logger) error {
	if logger == nil {
		return errors.New("owner command logger required")
	}
	timer := time.NewTicker(250 * time.Millisecond)
	defer timer.Stop()
	for ctx.Err() == nil {
		work, err := r.Once(ctx)
		if err != nil && ctx.Err() == nil {
			logOwnerCommandFailure(logger, err)
		}
		if work && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
	}
	return nil
}
