package postgres

import (
	"context"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

const routedClusterPrefix = "routed-cluster-v1:"
const mapCellLimit = 500

type routedClusterScope struct {
	clusterScope
	Route string `json:"route"`
}

// A cluster has the same grid on every primary. Each SQL batch aggregates all
// authorized points before limiting its cells. An overflowing batch causes a
// coarser retry of every batch, never a partial map of the first returned cells.
func (r *RoutedReads) MapMemories(ctx context.Context, snapshot access.Snapshot, owners []string,
	filter memory.Filter, bounds memory.Bounds, zoom float64, keys security.Keyring) ([]memory.MapItem, error) {
	if !bounds.Valid() || math.IsNaN(zoom) || math.IsInf(zoom, 0) {
		return nil, fault.New("invalid_request")
	}
	readable, err := requestOwners(snapshot, owners)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cell := 360 / math.Pow(2, math.Min(25, math.Floor(math.Max(0, zoom)))+3)
	for ; cell <= 360; cell *= 2 {
		merged := newMapCellMerge()
		err = r.visitOwnerBatches(ctx, snapshot, readable, func(ctx context.Context, store *Store, batch []string) error {
			cells, err := store.mapCellBatch(ctx, snapshot.Actor, batch, filter, bounds, cell, zoom >= 7)
			if err != nil {
				return err
			}
			return merged.add(cells)
		})
		if err != nil {
			return nil, err
		}
		if merged.overflow {
			continue
		}
		items, err := r.mapItems(snapshot.Actor, owners, filter, bounds, merged.items(), keys)
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(items)
		if err != nil {
			return nil, err
		}
		if len(encoded)+1024 <= memory.MapBodyBudgetBytes {
			return items, nil
		}
	}
	return nil, fault.New("dependency_unavailable")
}

// SQL batch size bounds locks and parameters, not the number of friends a
// caller may read. Only four batch transactions run concurrently per request.
func (r *RoutedReads) visitOwnerBatches(ctx context.Context, snapshot access.Snapshot, owners []string,
	fn func(context.Context, *Store, []string) error) error {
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
	return work.Wait()
}

func (r *RoutedReads) mapRoute(owners []string) string {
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

func (r *RoutedReads) mapItems(actor string, owners []string, filter memory.Filter, bounds memory.Bounds,
	cells []mapCell, keys security.Keyring) ([]memory.MapItem, error) {
	items := make([]memory.MapItem, 0, len(cells))
	route := r.mapRoute(owners)
	for _, cell := range cells {
		item := memory.MapItem{Type: "pin", Grid: &memory.GridCell{Size: cell.size, Column: cell.column, Row: cell.row},
			ID: cell.id, OwnerID: cell.owner, Title: cell.title, Count: cell.count,
			Lon: cell.sumX / float64(cell.count), Lat: cell.sumY / float64(cell.count), Bounds: cell.bounds}
		if cell.count > 1 {
			item.Type, item.ID, item.OwnerID, item.Title = "cluster", "", "", ""
			payload, err := json.Marshal(routedClusterScope{clusterScope{Filter: filter, Viewport: bounds, Cell: *item.Grid}, route})
			if err != nil {
				return nil, err
			}
			item.Token, err = keys.EncodeCursor(security.Cursor{Actor: actor, Filter: routedClusterPrefix + string(payload),
				ID: uuid.NewString(), ExpiresAt: time.Now().Add(10 * time.Minute)})
			if err != nil {
				return nil, err
			}
		}
		if cell.cover != nil {
			if item.Type == "pin" {
				item.Preview = cell.cover
			} else {
				item.Previews = []memory.MapPreview{*cell.cover}
			}
		}
		items = append(items, item)
	}
	return items, nil
}

func (r *RoutedReads) clusterFilter(actor string, owners []string, token string, keys security.Keyring) (memory.Filter, error) {
	signed, err := keys.DecodeScopedCursor(token, actor, routedClusterPrefix, time.Now())
	if err != nil {
		return memory.Filter{}, fault.New("invalid_cursor")
	}
	var scope routedClusterScope
	if json.Unmarshal([]byte(strings.TrimPrefix(signed.Filter, routedClusterPrefix)), &scope) != nil ||
		scope.Route != r.mapRoute(owners) || !scope.Viewport.Valid() || !scope.Cell.Valid() {
		return memory.Filter{}, fault.New("invalid_cursor")
	}
	scope.Filter.Bounds, scope.Filter.ClusterCell, scope.Filter.PublishedOnly = &scope.Viewport, &scope.Cell, true
	return scope.Filter, nil
}

func (r *RoutedReads) ExpandCluster(ctx context.Context, snapshot access.Snapshot, owners []string,
	token, cursor string, limit int, keys security.Keyring) (memory.Page, error) {
	filter, err := r.clusterFilter(snapshot.Actor, owners, token, keys)
	if err != nil {
		return memory.Page{}, err
	}
	return r.ListMemories(ctx, snapshot, owners, filter, limit, cursor, keys)
}
