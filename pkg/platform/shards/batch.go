package shards

import (
	"context"
	"errors"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// WithOwners executes one private read against owners already grouped by their
// physical primary. It rejects mixed-primary or oversized input, and pins every
// distinct bucket before invoking fn. The callback still applies the exact owner
// predicates and authorization rules; a shard is never an authorization scope.
func (r *Router) WithOwners(ctx context.Context, owners []string, fn func(context.Context, pgx.Tx) error) error {
	if len(owners) == 0 || len(owners) > 200 || fn == nil {
		return ErrRouteUnavailable
	}
	id := ""
	unique := map[int]Route{}
	for _, owner := range owners {
		route, err := r.catalog.Owner(owner)
		if err != nil || (id != "" && id != route.ShardID) {
			return ErrRouteUnavailable
		}
		id = route.ShardID
		unique[route.Bucket] = route
	}
	buckets := make([]int32, 0, len(unique))
	for bucket := range unique {
		buckets = append(buckets, int32(bucket))
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i] < buckets[j] })
	generations := make([]int64, len(buckets))
	for i, bucket := range buckets {
		generations[i] = unique[int(bucket)].Generation
	}
	return r.withRoute(ctx, Route{Bucket: -1, ShardID: id}, func(ctx context.Context, tx pgx.Tx, _ Route) error {
		if _, err := tx.Exec(ctx, `SELECT runtime.require_buckets($1,$2,$3,$4,$5)`, buckets, r.catalog.service, id, generations, r.catalog.epoch); err != nil {
			var databaseError *pgconn.PgError
			if errors.As(err, &databaseError) && databaseError.Code == "55000" {
				return ErrRouteUnavailable
			}
			return err
		}
		return fn(ctx, tx)
	})
}
