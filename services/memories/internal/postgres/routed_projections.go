package postgres

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedProjections supplies the complete private projection source. Owner
// pages are a recovery inventory; they never grant access to memory content.
type RoutedProjections struct{ reads *RoutedReads }

func NewRoutedProjections(router *shards.Router) (*RoutedProjections, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	return &RoutedProjections{reads: reads}, nil
}

// Every primary contributes a bounded page in one pinned root. Retained copies
// outside that primary's current buckets cannot enter the merged keyset page.
func (r *RoutedProjections) ProjectionOwners(ctx context.Context, after string) (wire.OwnersPage, error) {
	if after != "" && !canonicalID(after) {
		return wire.OwnersPage{}, fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	items := []wire.Revision{}
	var merge sync.Mutex
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, endpoint := range r.reads.router.Catalog().Endpoints() {
		if readCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			var page wire.OwnersPage
			err := r.reads.router.WithPartitionRead(readCtx, endpoint.ID, func(ctx context.Context, tx pgx.Tx, buckets []int32) error {
				var err error
				page, err = (&Store{Pool: tx, Epoch: r.reads.router.Catalog().Epoch()}).projectionOwners(ctx, after, buckets)
				return err
			})
			if err != nil {
				return routedError(err)
			}
			if len(page.Items) > wire.PageSize+1 {
				return fault.New("dependency_unavailable")
			}
			previous := after
			for _, item := range page.Items {
				route, err := r.reads.router.Catalog().Owner(item.OwnerID)
				if err != nil || route.ShardID != endpoint.ID || !r.validRevision(item, item.OwnerID) || item.OwnerID <= previous {
					return fault.New("dependency_unavailable")
				}
				previous = item.OwnerID
			}
			merge.Lock()
			items = append(items, page.Items...)
			slices.SortFunc(items, func(a, b wire.Revision) int { return cmp.Compare(a.OwnerID, b.OwnerID) })
			if len(items) > wire.PageSize+1 {
				items = items[:wire.PageSize+1]
			}
			merge.Unlock()
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return wire.OwnersPage{}, err
	}
	if err := ctx.Err(); err != nil {
		return wire.OwnersPage{}, routedError(err)
	}
	out := wire.OwnersPage{Items: items}
	if len(out.Items) > wire.PageSize {
		out.Items = out.Items[:wire.PageSize]
		out.Next = out.Items[len(out.Items)-1].OwnerID
	}
	return out, nil
}

func (r *RoutedProjections) owned(ctx context.Context, status identity.AccountStatus, epoch string, fn func(context.Context, *Store, pgx.Tx) error) error {
	if err := validateOwnerFact(status.ID, status); err != nil {
		return err
	}
	if epoch != r.reads.router.Catalog().Epoch() {
		return fault.New("state_conflict")
	}
	if status.State == "ACTIVE" && !status.Provisioned {
		return fault.New("dependency_unavailable")
	}
	return r.reads.ownedSQL(ctx, status.ID, fn)
}

func (r *RoutedProjections) validRevision(revision wire.Revision, owner string) bool {
	return revision.OwnerID == owner && canonicalID(owner) && revision.Generation > 0 && revision.Revision > 0 && revision.RecoveryEpoch == r.reads.router.Catalog().Epoch()
}

func validProjectionPoints(points []wire.Point) bool {
	seen := make(map[string]bool, len(points))
	previous := ""
	for _, point := range points {
		if !canonicalID(point.ID) || seen[point.ID] || point.ID <= previous || math.IsNaN(point.Longitude) || math.IsNaN(point.Latitude) ||
			point.Longitude < -180 || point.Longitude > 180 || point.Latitude < -90 || point.Latitude > 90 {
			return false
		}
		seen[point.ID] = true
		previous = point.ID
	}
	return true
}

func (r *RoutedProjections) ProjectionSnapshot(ctx context.Context, status identity.AccountStatus, q wire.SnapshotQuery) (wire.SnapshotPage, error) {
	if q.Revision < 0 || q.After != "" && (!canonicalID(q.After) || q.Revision == 0) {
		return wire.SnapshotPage{}, fault.New("invalid_request")
	}
	var out wire.SnapshotPage
	err := r.owned(ctx, status, q.RecoveryEpoch, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		out, err = store.ProjectionSnapshot(ctx, status, q)
		if err != nil {
			return err
		}
		if !r.validRevision(out.Revision, status.ID) || len(out.Items) > wire.PageSize || !validProjectionPoints(out.Items) {
			return fault.New("dependency_unavailable")
		}
		if len(out.Items) > 0 && out.Items[0].ID <= q.After || out.Next != "" && (len(out.Items) != wire.PageSize || out.Next != out.Items[len(out.Items)-1].ID) {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil {
		return wire.SnapshotPage{}, err
	}
	return out, nil
}

func (r *RoutedProjections) ProjectionDelta(ctx context.Context, status identity.AccountStatus, q wire.DeltaQuery) (wire.DeltaPage, error) {
	var out wire.DeltaPage
	err := r.owned(ctx, status, q.RecoveryEpoch, func(ctx context.Context, store *Store, _ pgx.Tx) error {
		var err error
		out, err = store.ProjectionDelta(ctx, status, q)
		if err != nil {
			return err
		}
		if !r.validRevision(out.Revision, status.ID) || out.FromRevision != q.AfterRevision || len(out.ChangedIDs) > wire.DeltaSize || len(out.Items) > wire.DeltaSize || !validProjectionPoints(out.Items) {
			return fault.New("dependency_unavailable")
		}
		changed := make(map[string]bool, len(out.ChangedIDs))
		for _, id := range out.ChangedIDs {
			if !canonicalID(id) || changed[id] {
				return fault.New("dependency_unavailable")
			}
			changed[id] = true
		}
		for _, point := range out.Items {
			if !changed[point.ID] {
				return fault.New("dependency_unavailable")
			}
		}
		return nil
	})
	if err != nil {
		return wire.DeltaPage{}, err
	}
	return out, nil
}
