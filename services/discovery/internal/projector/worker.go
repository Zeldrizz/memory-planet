// Package projector maintains bounded, restartable owner snapshots. Events only
// schedule work; a complete segment always comes from the authoritative owner.
package projector

import (
	"context"
	"errors"
	"math"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/fault"
)

var ErrIdle = errors.New("projection work idle")

type Build struct {
	BaseID                      string
	BaseRevision                int64
	OwnerID, ID, LeaseID, After string
	Generation, Revision        int64
}
type InventoryLease struct {
	After string
	ID    string
}

type Repository interface {
	ApplyDelta(context.Context, Build, wire.DeltaPage) error
	InventoryCursor(context.Context) (InventoryLease, error)
	InventoryPage(context.Context, InventoryLease, wire.OwnersPage) error
	ClaimBuild(context.Context) (Build, error)
	ApplyPage(context.Context, Build, wire.SnapshotPage) error
	RetryBuild(context.Context, Build, bool) error
	CollectOldPoints(context.Context) error
}
type Source interface {
	Delta(context.Context, string, wire.DeltaQuery) (wire.DeltaPage, error)
	Owners(context.Context, string) (wire.OwnersPage, error)
	Snapshot(context.Context, string, wire.SnapshotQuery) (wire.SnapshotPage, error)
}
type Worker struct {
	Repository Repository
	Source     Source
	Epoch      string
}

func (w Worker) Inventory(ctx context.Context) error {
	lease, err := w.Repository.InventoryCursor(ctx)
	if err != nil {
		return err
	}
	page, err := w.Source.Owners(ctx, lease.After)
	if err != nil {
		return err
	}
	if err := ValidateInventory(lease.After, page, w.Epoch); err != nil {
		return err
	}
	return w.Repository.InventoryPage(ctx, lease, page)
}

func ValidateInventory(after string, page wire.OwnersPage, epoch string) error {
	if len(page.Items) > wire.PageSize {
		return fault.New("dependency_unavailable")
	}
	last := after
	for _, item := range page.Items {
		if !wire.ValidID(item.OwnerID) || item.OwnerID <= last || item.Generation < 1 || item.Revision < 1 ||
			item.RecoveryEpoch != epoch {
			return fault.New("dependency_unavailable")
		}
		last = item.OwnerID
	}
	if page.Next != "" && (page.Next != last || len(page.Items) != wire.PageSize) {
		return fault.New("dependency_unavailable")
	}
	return nil
}
func (w Worker) Step(ctx context.Context) error {
	build, err := w.Repository.ClaimBuild(ctx)
	if err != nil {
		return err
	}

	if build.BaseID != "" && build.BaseRevision > 0 && build.Revision == 0 && build.After == "" {
		delta, e := w.Source.Delta(
			ctx,
			build.OwnerID,
			wire.DeltaQuery{
				AfterRevision: build.BaseRevision,
				Generation:    build.Generation,
				RecoveryEpoch: w.Epoch,
			},
		)
		if e == nil && delta.Complete {
			e = validateDelta(build, delta, w.Epoch)
			if e == nil {
				e = w.Repository.ApplyDelta(ctx, build, delta)
			}
		}
		if e != nil {
			return errors.Join(e, w.Repository.RetryBuild(ctx, build, fault.Code(e) == "version_conflict"))
		}
		if delta.Complete {
			return nil
		}
	}
	page, err := w.Source.Snapshot(
		ctx,
		build.OwnerID,
		wire.SnapshotQuery{Revision: build.Revision, After: build.After, RecoveryEpoch: w.Epoch},
	)
	if err == nil {
		err = validatePage(build, page, w.Epoch)
	}
	if err == nil {
		err = w.Repository.ApplyPage(ctx, build, page)
	}
	if err != nil {
		// The retry uses its original lease. A stale worker cannot reset another
		// worker's cursor, a newer generation, or a completed deletion fence.
		retryErr := w.Repository.RetryBuild(ctx, build, fault.Code(err) == "version_conflict")
		return errors.Join(err, retryErr)
	}
	return nil
}
func validatePage(b Build, p wire.SnapshotPage, epoch string) error {
	if p.OwnerID != b.OwnerID || p.Generation != b.Generation || p.RecoveryEpoch != epoch ||
		p.Revision.Revision < 1 ||
		(b.Revision != 0 && b.Revision != p.Revision.Revision) {
		return fault.New("version_conflict")
	}
	if len(p.Items) > wire.PageSize || (p.Tombstoned && (len(p.Items) > 0 || p.Next != "")) {
		return fault.New("dependency_unavailable")
	}
	last := b.After
	for _, item := range p.Items {
		if !wire.ValidID(item.ID) || item.ID <= last || math.IsNaN(item.Longitude) ||
			math.IsNaN(item.Latitude) ||
			item.Longitude < -180 ||
			item.Longitude > 180 ||
			item.Latitude < -90 ||
			item.Latitude > 90 {
			return fault.New("dependency_unavailable")
		}
		last = item.ID
	}
	if p.Next != "" && (p.Next != last || len(p.Items) != wire.PageSize) {
		return fault.New("dependency_unavailable")
	}
	return nil
}

func validateDelta(b Build, p wire.DeltaPage, epoch string) error {
	if p.OwnerID != b.OwnerID || p.Generation != b.Generation || p.RecoveryEpoch != epoch || p.Tombstoned ||
		!p.Complete ||
		p.FromRevision != b.BaseRevision ||
		p.Revision.Revision < p.FromRevision ||
		p.Revision.Revision-p.FromRevision > wire.DeltaSize ||
		len(p.ChangedIDs) > wire.DeltaSize {
		return fault.New("dependency_unavailable")
	}
	ids := make(map[string]bool, len(p.ChangedIDs))
	for _, id := range p.ChangedIDs {
		if !wire.ValidID(id) || ids[id] {
			return fault.New("dependency_unavailable")
		}
		ids[id] = true
	}
	points := make(map[string]bool, len(p.Items))
	for _, point := range p.Items {
		if !ids[point.ID] || points[point.ID] || math.IsNaN(point.Longitude) || math.IsNaN(point.Latitude) ||
			point.Longitude < -180 ||
			point.Longitude > 180 ||
			point.Latitude < -90 ||
			point.Latitude > 90 {
			return fault.New("dependency_unavailable")
		}
		points[point.ID] = true
	}
	return nil
}
