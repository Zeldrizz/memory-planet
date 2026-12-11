package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type RoutedTrash struct {
	reads   *RoutedReads
	scanner *shards.QueueScanner
	keys    securetoken.Keyring
}

func NewRoutedTrash(router *shards.Router, keys securetoken.Keyring) (*RoutedTrash, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	scanner, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &RoutedTrash{reads: reads, scanner: scanner, keys: keys}, nil
}

// Expire starts purging one overdue record through the normal journal and attachment
// commands. A scan only discovers a candidate. The owner transaction determines
// whether the same generation is still overdue.
func (r *RoutedTrash) Expire(ctx context.Context) (bool, error) {
	candidate, err := r.find(ctx, "m.state='TRASHED' AND m.purge_after<=statement_timestamp()")
	if err != nil || candidate.ID == "" {
		return false, err
	}
	var expired bool
	err = r.reads.ownedSQL(ctx, candidate.OwnerID, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		// Use the ordinary owner-before-memory lock order. If a restore
		// changed the generation while waiting, the old lead has no effect.
		var active bool
		if err := tx.QueryRow(ctx, `
            SELECT state='ACTIVE' AND NOT tombstoned FROM app.subjects WHERE id=$1 FOR UPDATE`,
			candidate.OwnerID).Scan(&active); err != nil || !active {
			return err
		}
		record := candidate
		var now time.Time
		err := tx.QueryRow(ctx, `
            SELECT state,version,purge_after,clock_timestamp()
            FROM app.memories
            WHERE owner_id=$1 AND id=$2 AND lifecycle_generation=$3 AND state='TRASHED'
            FOR UPDATE`, record.OwnerID, record.ID, record.Generation).
			Scan(&record.State, &record.Version, &record.PurgeAfter, &now)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil || record.PurgeAfter == nil || now.Before(*record.PurgeAfter) {
			return err
		}
		change, err := record.Transition(record.Version, "purge", now, false)
		if err != nil {
			return err
		}
		if _, err := store.applyMemoryTransition(ctx, tx, record, change, r.keys); err != nil {
			return err
		}
		expired = true
		return auditAs(ctx, tx, record.OwnerID, "", "memory.purge", "memory", record.ID, record.Version+1)
	})
	return expired && err == nil, err
}

// The predicate comes from the two fixed lifecycle queries in this package.
func (r *RoutedTrash) find(ctx context.Context, predicate string) (memory.Record, error) {
	var candidate memory.Record
	found, err := r.scanner.Scan(ctx, func(ctx context.Context, w shards.BucketWindow) (bool, error) {
		err := r.reads.router.WithShard(ctx, w.ShardID, func(ctx context.Context, tx pgx.Tx) error {
			return tx.QueryRow(ctx, `
                SELECT work.owner_id::text,work.id::text,work.lifecycle_generation
                FROM runtime.current_buckets('memories',$1,$2,$3,$4) AS active
                CROSS JOIN LATERAL (
                    SELECT m.owner_id,m.id,m.lifecycle_generation,m.purge_after
                    FROM app.memories AS m JOIN app.subjects AS s ON s.id=m.owner_id
                    WHERE runtime.owner_bucket(m.owner_id)=active.bucket
                        AND s.state='ACTIVE' AND NOT s.tombstoned
                        AND (`+predicate+`)
                    ORDER BY m.purge_after,m.id LIMIT 1
                ) AS work
                ORDER BY work.purge_after,work.id LIMIT 1`,
				w.ShardID, r.reads.router.Catalog().Epoch(), w.Buckets, w.Generations).
				Scan(&candidate.OwnerID, &candidate.ID, &candidate.Generation)
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil || !found {
		return memory.Record{}, routedError(err)
	}
	return candidate, nil
}
