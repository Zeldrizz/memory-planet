package shards

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// WithPartitionRead pins every bucket assigned to one primary before a bounded
// administrative directory read. It does not authorize the caller: the service
// must authenticate an administrator first and project metadata only. Ordinary
// user reads and effects continue to use WithOwner/WithOwners.
//
// A fenced or stale bucket fails the complete read. SQL must restrict rows to
// the supplied buckets, excluding retained copies from an earlier placement.
func (r *Router) WithPartitionRead(ctx context.Context, id string, fn func(context.Context, pgx.Tx, []int32) error) error {
	if r.catalog == nil || r.shards[id] == nil || fn == nil {
		return ErrRouteUnavailable
	}
	buckets := []int32{}
	generations := []int64{}
	for _, route := range r.catalog.routes {
		if route.ShardID == id {
			buckets = append(buckets, int32(route.Bucket))
			generations = append(generations, route.Generation)
		}
	}
	if len(buckets) == 0 {
		return ErrRouteUnavailable
	}
	return r.withRoute(ctx, Route{Bucket: -1, ShardID: id}, func(ctx context.Context, tx pgx.Tx, _ Route) error {
		// require_buckets accepts at most 200 entries. Every chunk is pinned
		// in ascending order in this same root transaction before any row read.
		for start := 0; start < len(buckets); start += 200 {
			end := min(start+200, len(buckets))
			if _, err := tx.Exec(ctx, `SELECT runtime.require_buckets($1,$2,$3,$4,$5)`,
				buckets[start:end], r.catalog.service, id, generations[start:end], r.catalog.epoch); err != nil {
				var databaseError *pgconn.PgError
				if errors.As(err, &databaseError) && databaseError.Code == "55000" {
					return ErrRouteUnavailable
				}
				return err
			}
		}
		return fn(ctx, tx, buckets)
	})
}
