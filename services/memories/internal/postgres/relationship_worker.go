package postgres

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// Once takes only a bounded lead. Execute claims its owner-local lease after
// this root closes; no Identity RPC or participant SQL runs inside a lead scan.
func (r *RoutedRelations) Once(ctx context.Context) (bool, error) {
	var actor, id string
	found, err := r.scanner.Scan(ctx, func(ctx context.Context, window shards.BucketWindow) (bool, error) {
		err := r.router.WithShard(ctx, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT head.actor_id::text,head.id::text
            FROM runtime.current_buckets('memories',$1,$2,$3,$4) AS active CROSS JOIN LATERAL (
                SELECT c.actor_id,c.id,c.available_at FROM app.relationship_commands c
                WHERE c.owner_bucket=active.bucket AND c.state='ACCEPTED' AND c.available_at<=clock_timestamp()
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
		return false, routedRelationError(err)
	}
	_, err = r.Execute(ctx, actor, id)
	return true, err
}

func (r *RoutedRelations) Run(ctx context.Context, logger *slog.Logger) error {
	if logger == nil {
		return errors.New("relationship coordinator logger required")
	}
	timer := time.NewTicker(250 * time.Millisecond)
	defer timer.Stop()
	for ctx.Err() == nil {
		work, err := r.Once(ctx)
		if err != nil && ctx.Err() == nil {
			logger.Warn("relationship command retry", "error_code", fault.Code(err))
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
