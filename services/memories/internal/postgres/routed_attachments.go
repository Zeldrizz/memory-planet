package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedAttachments owns the logical attachment lifecycle independently of
// map/list reads and of the Media service's physical file lifecycle.
type RoutedAttachments struct {
	reads *RoutedReads
}

func NewRoutedAttachments(router *shards.Router) (*RoutedAttachments, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	return &RoutedAttachments{reads: reads}, nil
}

// A logical attachment belongs to the memory's storage owner. Its owner is an
// explicit routing input; an asset UUID alone never causes a primary scan.
func (r *RoutedAttachments) withAttachmentOwner(ctx context.Context, snapshot access.Snapshot, owner string, fn func(context.Context, *Store) error) error {
	owners, err := requestOwners(snapshot, []string{owner})
	if err != nil {
		return err
	}
	if len(owners) == 0 {
		return fault.New("resource_not_found")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return r.reads.withOwners(ctx, snapshot, owners, func(store *Store) error {
		return fn(ctx, store)
	})
}

func (r *RoutedAttachments) ReserveAttachment(ctx context.Context, snapshot access.Snapshot, input wire.Reservation) (wire.Receipt, error) {
	if err := attachment.ValidateReservation(input); err != nil {
		return wire.Receipt{}, err
	}
	if input.OwnerID != snapshot.Actor || input.RecoveryEpoch != r.reads.router.Catalog().Epoch() {
		return wire.Receipt{}, fault.New("operation_not_allowed")
	}
	var result wire.Receipt
	err := r.withAttachmentOwner(ctx, snapshot, input.OwnerID, func(ctx context.Context, store *Store) error {
		var err error
		result, err = store.ReserveAttachment(ctx, input)
		return err
	})
	if err != nil {
		return wire.Receipt{}, err
	}
	return result, nil
}

func (r *RoutedAttachments) BindAttachment(ctx context.Context, snapshot access.Snapshot, fence wire.Fence) (wire.Receipt, error) {
	if err := attachment.ValidateFence(fence); err != nil {
		return wire.Receipt{}, err
	}
	if fence.OwnerID != snapshot.Actor || fence.RecoveryEpoch != r.reads.router.Catalog().Epoch() {
		return wire.Receipt{}, fault.New("operation_not_allowed")
	}
	var result wire.Receipt
	err := r.withAttachmentOwner(ctx, snapshot, fence.OwnerID, func(ctx context.Context, store *Store) error {
		var err error
		result, err = store.BindAttachment(ctx, fence)
		return err
	})
	if err != nil {
		return wire.Receipt{}, err
	}
	return result, nil
}

func (r *RoutedAttachments) AuthorizeMedia(ctx context.Context, snapshot access.Snapshot, owner, asset, variant string) (wire.Permission, error) {
	if !canonicalID(asset) || variant != "" && !canonicalID(variant) {
		return wire.Permission{}, fault.New("invalid_request")
	}
	var permission wire.Permission
	err := r.withAttachmentOwner(ctx, snapshot, owner, func(ctx context.Context, store *Store) error {
		var err error
		permission, err = store.authorizeMedia(ctx, snapshot.Actor, owner, asset, variant)
		return err
	})
	if err != nil {
		return wire.Permission{}, err
	}
	return permission, nil
}

// Physical diagnostics and original metadata belong only to the storage owner.
// A collaborator's editing rights do not grant an original-file delegation.
func (r *RoutedAttachments) InspectAttachment(ctx context.Context, snapshot access.Snapshot, owner, asset string) (wire.LogicalStatus, error) {
	if !canonicalID(asset) {
		return wire.LogicalStatus{}, fault.New("invalid_request")
	}
	if owner != snapshot.Actor {
		return wire.LogicalStatus{}, fault.New("resource_not_found")
	}
	var result wire.LogicalStatus
	err := r.withAttachmentOwner(ctx, snapshot, owner, func(ctx context.Context, store *Store) error {
		var err error
		result, err = store.inspectAttachment(ctx, snapshot.Actor, owner, asset)
		return err
	})
	if err != nil {
		return wire.LogicalStatus{}, err
	}
	return result, nil
}

// The caller obtains a fresh authoritative Identity status before this method.
// A callback needs no user session: an account deletion or lifecycle change
// turns the old result terminal. No SQL root remains open during that RPC.
func (r *RoutedAttachments) ApplyAttachment(ctx context.Context, input wire.Result, status identity.AccountStatus) (wire.Receipt, error) {
	if err := attachment.ValidateResult(input); err != nil {
		return wire.Receipt{}, err
	}
	if input.Fence.RecoveryEpoch != r.reads.router.Catalog().Epoch() {
		return wire.Receipt{}, fault.New("state_conflict")
	}
	if status.ID != input.Fence.OwnerID || status.Generation < 1 || status.Version < 1 || status.AuthVersion < 1 {
		return wire.Receipt{}, fault.New("dependency_unavailable")
	}
	switch status.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
	default:
		return wire.Receipt{}, fault.New("dependency_unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result wire.Receipt
	err := r.reads.router.WithOwner(ctx, input.Fence.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		store := &Store{Pool: tx, Epoch: r.reads.router.Catalog().Epoch()}
		var err error
		result, err = store.ApplyAttachment(ctx, input, status)
		return err
	})
	if err != nil {
		return wire.Receipt{}, routedError(err)
	}
	return result, nil
}
