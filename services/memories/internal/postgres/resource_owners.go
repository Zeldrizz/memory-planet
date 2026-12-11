package postgres

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

type ResourceOwners struct {
	router  *shards.Router
	scanner *shards.QueueScanner
}

func NewResourceOwners(router *shards.Router) (*ResourceOwners, error) {
	scanner, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &ResourceOwners{router: router, scanner: scanner}, nil
}

// Lookup selects one directory bucket. The caller must pass the returned
// owner to the ordinary, authorization-aware resource read.
func (r *ResourceOwners) Lookup(ctx context.Context, kind, id string) (string, error) {
	switch kind {
	case "memory", "collection", "asset":
	default:
		return "", fault.New("invalid_request")
	}
	bucket, err := shards.OwnerBucket(id)
	if err != nil {
		return "", fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	var owner string
	err = r.router.WithBucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		err := tx.QueryRow(ctx, `
SELECT owner_id::text FROM app.resource_owners
WHERE kind=$1 AND resource_id=$2 AND owner_id IS NOT NULL`, kind, id).Scan(&owner)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return "", routedError(err)
	}
	return owner, nil
}

type ownerWork struct {
	kind, resource, owner, lease string
	removed                      bool
}

func (r *ResourceOwners) Run(ctx context.Context, logger *slog.Logger) error {
	for ctx.Err() == nil {
		found, err := r.Once(ctx)
		if err == nil && found {
			continue
		}
		if err != nil && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).Warn("resource owner directory retry")
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

func (r *ResourceOwners) Once(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var work ownerWork
	found, err := r.scanner.Scan(ctx, func(ctx context.Context, window shards.BucketWindow) (bool, error) {
		err := r.router.WithShard(ctx, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, `
WITH candidate AS (
    SELECT w.kind,w.resource_id
    FROM runtime.current_buckets('memories',$1,$2,$3,$4) AS active
    CROSS JOIN LATERAL (
        SELECT kind,resource_id,next_attempt
        FROM app.resource_owner_work
        WHERE owner_bucket=active.bucket AND next_attempt<=clock_timestamp()
        ORDER BY next_attempt,kind,resource_id LIMIT 1
        FOR UPDATE SKIP LOCKED
    ) w ORDER BY w.next_attempt,w.kind,w.resource_id LIMIT 1
)
UPDATE app.resource_owner_work w
SET lease_token=gen_random_uuid(), next_attempt=clock_timestamp()+interval '30 seconds'
FROM candidate c WHERE w.kind=c.kind AND w.resource_id=c.resource_id
RETURNING w.kind,w.resource_id::text,w.owner_id::text,w.lease_token::text,w.removed`,
				window.ShardID, r.router.Catalog().Epoch(), window.Buckets, window.Generations).
				Scan(&work.kind, &work.resource, &work.owner, &work.lease, &work.removed)
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil || !found {
		return false, routedError(err)
	}
	if err := r.apply(ctx, work); err != nil {
		return true, err
	}
	err = r.router.WithOwner(ctx, work.owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		_, err := tx.Exec(ctx, `
DELETE FROM app.resource_owner_work WHERE kind=$1 AND resource_id=$2 AND owner_id=$3 AND lease_token=$4`,
			work.kind, work.resource, work.owner, work.lease)
		return err
	})
	return true, routedError(err)
}

func (r *ResourceOwners) apply(ctx context.Context, work ownerWork) error {
	bucket, err := shards.OwnerBucket(work.resource)
	if err != nil {
		return fault.New("state_conflict")
	}
	return routedError(r.router.WithBucket(ctx, bucket, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		// Once the owner is removed, an old create can never resurrect it.
		// A different owner for the same resource ID is an invariant violation.
		tag, err := tx.Exec(ctx, `
INSERT INTO app.resource_owners AS entry(kind,resource_id,owner_id)
VALUES($1,$2,CASE WHEN $4 THEN NULL ELSE $3::uuid END)
ON CONFLICT(kind,resource_id) DO UPDATE SET owner_id=CASE WHEN $4 THEN NULL ELSE entry.owner_id END
WHERE entry.owner_id=$3 OR entry.owner_id IS NULL`, work.kind, work.resource, work.owner, work.removed)
		if err == nil && tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return err
	}))
}
