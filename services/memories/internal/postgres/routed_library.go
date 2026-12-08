package postgres

import (
	"cmp"
	"context"
	"slices"

	"golang.org/x/sync/errgroup"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func (r *RoutedReads) Library(ctx context.Context, snapshot access.Snapshot, owner string, kind library.Kind, id string) ([]library.Node, error) {
	if libraryTable(kind) == "" || !canonicalID(id) {
		return nil, fault.New("invalid_request")
	}
	owners, err := requestOwners(snapshot, []string{owner})
	if err != nil {
		return nil, err
	}
	if len(owners) == 0 {
		return nil, fault.New("resource_not_found")
	}
	var nodes []library.Node
	err = r.withOwners(ctx, snapshot, owners, func(store *Store) error {
		var err error
		nodes, err = store.libraryRows(ctx, snapshot.Actor, kind, id, paging.Query{Limit: 1}, kind == library.Collection, owners)
		return err
	})
	if err != nil {
		return nil, err
	}
	return nodes, nil
}

// Owners are explicit. The SQL of a primary cannot discover other co-located
// authors or use a retained copy belonging to an owner routed elsewhere.
func (r *RoutedReads) ListLibrary(ctx context.Context, snapshot access.Snapshot, owners []string,
	kind library.Kind, shared bool, limit int, cursor string, keys security.Keyring) (paging.Page[library.Node], error) {
	empty := paging.Page[library.Node]{Items: []library.Node{}}
	owners = slices.Clone(owners)
	slices.Sort(owners)
	owners = slices.Compact(owners)
	if !shared && (len(owners) != 1 || owners[0] != snapshot.Actor) {
		return empty, fault.New("invalid_request")
	}
	readable, err := requestOwners(snapshot, owners)
	if err != nil {
		return empty, err
	}
	q, err := libraryQuery(keys, snapshot.Actor, kind, shared, owners,
		r.router.Catalog().Epoch(), r.router.Catalog().Version(), limit, cursor)
	if err != nil {
		return empty, err
	}
	groups, err := r.router.Catalog().Groups(readable)
	if err != nil {
		return empty, fault.New("invalid_request")
	}
	merged := newBoundedMerge(limit+1, func(a, b library.Node) int { return cmp.Compare(a.ID, b.ID) })
	work, workCtx := errgroup.WithContext(ctx)
	work.SetLimit(4)
	for _, group := range groups {
		for start := 0; start < len(group.Owners); start += 200 {
			batch := group.Owners[start:min(start+200, len(group.Owners))]
			work.Go(func() error {
				return r.withOwners(workCtx, snapshot, batch, func(store *Store) error {
					nodes, err := store.libraryRows(workCtx, snapshot.Actor, kind, "", q, shared, batch)
					if err == nil {
						merged.add(nodes)
					}
					return err
				})
			})
		}
	}
	if err := work.Wait(); err != nil {
		return empty, err
	}
	return libraryPage(keys, q, merged.items())
}
