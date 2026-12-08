package postgres

import (
	"context"
	"slices"
	"time"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

func (r *RoutedReads) SpatialRevision(ctx context.Context, snapshot access.Snapshot, owner string) (wire.Revision, error) {
	readable, err := requestOwners(snapshot, []string{owner})
	if err != nil {
		return wire.Revision{}, err
	}
	if len(readable) == 0 {
		return wire.Revision{}, fault.New("resource_not_found")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var revision wire.Revision
	err = r.withOwners(ctx, snapshot, readable, func(store *Store) error {
		var err error
		revision, err = store.SpatialRevision(ctx, owner)
		// A freshly provisioned, active owner must have its mandatory revision row.
		if fault.Code(err) == "resource_not_found" {
			return fault.Wrap("dependency_unavailable", err)
		}
		return err
	})
	if err != nil {
		return wire.Revision{}, err
	}
	return revision, nil
}

func (r *RoutedReads) MapCandidates(ctx context.Context, snapshot access.Snapshot, owners []string,
	filter memory.Filter, bounds memory.Bounds, zoom float64, keys security.Keyring, proof *wire.Candidates) ([]memory.MapItem, error) {
	return r.mapMemories(ctx, snapshot, owners, filter, bounds, zoom, keys, proof)
}

// The proof can narrow only a complete single-owner query. Recheck its revision
// under the same SQL root and share lock as the aggregate and cover selection,
// including every coarsening retry. A complete empty slice must stay non-nil:
// SQL NULL means a full read, while an empty UUID array means no candidates.
func candidateIDs(ctx context.Context, store *Store, actor string, owners []string, filter memory.Filter, proof *wire.Candidates) ([]string, error) {
	if proof == nil || len(owners) != 1 || owners[0] != proof.OwnerID || proof.OwnerID != mapread.SingleOwner(actor, filter) ||
		proof.RecoveryEpoch != store.Epoch || !proof.ValidFor(proof.Revision) {
		return nil, nil
	}
	current, err := store.SpatialRevision(ctx, proof.OwnerID)
	if fault.Code(err) == "resource_not_found" {
		return nil, fault.Wrap("dependency_unavailable", err)
	}
	if err != nil {
		return nil, err
	}
	if !proof.ValidFor(current) {
		return nil, nil
	}
	return append([]string{}, proof.IDs...), nil
}

type mapRequest struct {
	reads    *RoutedReads
	snapshot access.Snapshot
	owners   []string
}

// MapRequest binds the complete mapread port to an explicit owner selection.
// Constructing the request opens no SQL transaction. Each method owns and
// closes its short physical-root transactions before returning to the caller.
func (r *RoutedReads) MapRequest(snapshot access.Snapshot, owners []string) (mapread.Repository, error) {
	if _, err := requestOwners(snapshot, owners); err != nil {
		return nil, err
	}
	snapshot.Statuses = slices.Clone(snapshot.Statuses)
	snapshot.Profiles = slices.Clone(snapshot.Profiles)
	owners = slices.Clone(owners)
	slices.Sort(owners)
	owners = slices.Compact(owners)
	return &mapRequest{reads: r, snapshot: snapshot, owners: owners}, nil
}
func (r *mapRequest) SpatialRevision(ctx context.Context, owner string) (wire.Revision, error) {
	if !slices.Contains(r.owners, owner) {
		return wire.Revision{}, fault.New("resource_not_found")
	}
	return r.reads.SpatialRevision(ctx, r.snapshot, owner)
}
func (r *mapRequest) MapCandidates(ctx context.Context, actor string, filter memory.Filter, bounds memory.Bounds,
	zoom float64, keys security.Keyring, proof *wire.Candidates) ([]memory.MapItem, error) {
	if actor != r.snapshot.Actor {
		return nil, fault.New("authentication_required")
	}
	return r.reads.MapCandidates(ctx, r.snapshot, r.owners, filter, bounds, zoom, keys, proof)
}
