package postgres

import (
	"context"
	"encoding/json"
	"slices"

	"golang.org/x/sync/errgroup"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// SQL batch size bounds locks and parameters, not the number of friends a
// caller may read. Only four batch transactions run concurrently per request.
func (r *RoutedReads) visitOwnerBatches(ctx context.Context, snapshot access.Snapshot, owners []string,
	fn func(context.Context, *Store, []string) error) error {
	if err := ctx.Err(); err != nil {
		return routedError(err)
	}
	groups, err := r.router.Catalog().Groups(owners)
	if err != nil {
		return fault.New("invalid_request")
	}
	work, workCtx := errgroup.WithContext(ctx)
	work.SetLimit(4)
	for _, group := range groups {
		for start := 0; start < len(group.Owners); start += 200 {
			batch := group.Owners[start:min(start+200, len(group.Owners))]
			work.Go(func() error {
				return r.withOwners(workCtx, snapshot, batch, func(store *Store) error { return fn(workCtx, store, batch) })
			})
		}
	}
	if err := work.Wait(); err != nil {
		return err
	}
	return routedError(ctx.Err())
}

func (r *RoutedReads) ownerRouteKey(owners []string) string {
	owners = slices.Clone(owners)
	slices.Sort(owners)
	owners = slices.Compact(owners)
	raw, _ := json.Marshal(struct {
		Owners  []string `json:"owners"`
		Epoch   string   `json:"epoch"`
		Version int64    `json:"version"`
	}{owners, r.router.Catalog().Epoch(), r.router.Catalog().Version()})
	return security.HexHash(raw)
}
