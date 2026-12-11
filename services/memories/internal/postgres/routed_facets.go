package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"strings"
	"time"

	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func facetQuery(keys security.Keyring, actor, route string, limit int, cursor string) (paging.Query, error) {
	raw, _ := json.Marshal(struct{ Purpose, Route string }{"memoryplanet/memory-filters/v1", route})
	q, err := paging.Decode(keys, actor, security.HexHash(raw), cursor, limit, time.Now().UTC())
	if err == nil && q.After != "" {
		kind, id, ok := strings.Cut(q.After, ":")
		if !ok || !facetKind(kind) || !canonicalID(id) {
			return paging.Query{}, fault.New("invalid_cursor")
		}
	}
	return q, err
}
func facetKind(kind string) bool {
	return kind == "authors" || kind == "categories" || kind == "tags" || kind == "collections"
}
func completeFacets(keys security.Keyring, q paging.Query, rows []memory.Facet) (paging.Page[memory.Facet], error) {
	previous := ""
	for _, row := range rows {
		if !facetKind(row.Kind) || !canonicalID(row.ID) || row.Name == "" ||
			row.Kind == "authors" && row.OwnerID != "" || row.Kind != "authors" && !canonicalID(row.OwnerID) || row.Key() <= previous {
			return paging.Page[memory.Facet]{}, fault.New("dependency_unavailable")
		}
		previous = row.Key()
	}
	return projectionPage(keys, q, rows, func(row memory.Facet) string { return row.Key() })
}

func (r *RoutedReads) ListMemoryFilters(ctx context.Context, snapshot access.Snapshot, owners []string,
	limit int, cursor string, keys security.Keyring) (paging.Page[memory.Facet], error) {
	empty := paging.Page[memory.Facet]{}
	readable, err := requestOwners(snapshot, owners)
	if err != nil {
		return empty, err
	}
	q, err := facetQuery(keys, snapshot.Actor, r.ownerRouteKey(owners), limit, cursor)
	if err != nil {
		return empty, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	merged := newBoundedMerge(q.Limit+1, func(a, b memory.Facet) int { return cmp.Compare(a.Key(), b.Key()) })
	err = r.visitOwnerBatches(ctx, snapshot, readable, func(ctx context.Context, store *Store, batch []string) error {
		rows, err := store.memoryFilterRows(ctx, snapshot.Actor, batch, q)
		if err == nil {
			merged.add(rows)
		}
		return err
	})
	if err != nil {
		return empty, err
	}
	return completeFacets(keys, q, merged.items())
}

func (s *Store) ListMemoryFilters(ctx context.Context, actor string, limit int, cursor string, keys security.Keyring) (paging.Page[memory.Facet], error) {
	q, err := facetQuery(keys, actor, s.Epoch, limit, cursor)
	if err != nil {
		return paging.Page[memory.Facet]{}, err
	}
	rows, err := s.memoryFilterRows(ctx, actor, nil, q)
	if err != nil {
		return paging.Page[memory.Facet]{}, err
	}
	return completeFacets(keys, q, rows)
}
