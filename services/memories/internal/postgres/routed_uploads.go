package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedUploads owns logical upload reservations. Media owns physical files
// and quota; neither an upload UUID nor a retained copy selects a primary.
type RoutedUploads struct {
	reads     *RoutedReads
	directory access.Directory
}

func NewRoutedUploads(router *shards.Router, directory access.Directory) (*RoutedUploads, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if directory == nil {
		return nil, errors.New("fresh Identity directory required")
	}
	return &RoutedUploads{reads: reads, directory: directory}, nil
}

func (r *RoutedUploads) owner(ctx context.Context, owner string, fn func(context.Context, *Store, pgx.Tx) error) error {
	if !canonicalID(owner) {
		return fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.reads.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return (&Store{Pool: tx, Epoch: r.reads.router.Catalog().Epoch()}).InTx(ctx, func(tx pgx.Tx) error {
			return fn(ctx, &Store{Pool: tx, Epoch: r.reads.router.Catalog().Epoch()}, tx)
		})
	}))
}

// status runs before the owner transaction. Inactive facts are still useful:
// a confirmed Media response then admits cancellation of the old reservation.
func (r *RoutedUploads) status(ctx context.Context, owner string) (identity.AccountStatus, error) {
	if !canonicalID(owner) {
		return identity.AccountStatus{}, fault.New("invalid_request")
	}
	batch, err := r.directory.Statuses(ctx, []string{owner})
	if err != nil {
		return identity.AccountStatus{}, routedError(err)
	}
	if len(batch.Items) != 1 {
		return identity.AccountStatus{}, fault.New("dependency_unavailable")
	}
	status := batch.Items[0]
	if status.ID != owner || status.Generation < 1 || status.Version < 1 || status.AuthVersion < 1 {
		return identity.AccountStatus{}, fault.New("dependency_unavailable")
	}
	switch status.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
		return status, nil
	}
	return identity.AccountStatus{}, fault.New("dependency_unavailable")
}

func (r *RoutedUploads) validPreparation(owner, id string, input wire.Preparation) bool {
	f := input.Fence
	if attachment.ValidateFence(f) != nil || f.OwnerID != owner || f.UploadID != id ||
		f.RecoveryEpoch != r.reads.router.Catalog().Epoch() || len(input.RequestHash) != 32 || input.Kind != uploads.Kind(input.Input) {
		return false
	}
	normalized := input.Input
	if uploads.Validate(&normalized, wire.MaxBytes) != nil || normalized != input.Input {
		return false
	}
	if ref := input.Import; ref != nil {
		if !canonicalID(ref.ID) || !canonicalID(ref.ItemKey) || !canonicalID(ref.FileKey) || ref.Kind != "IMPORT" ||
			ref.OwnerID != owner || ref.OwnerGeneration != f.OwnerGeneration || ref.RecoveryEpoch != f.RecoveryEpoch || ref.Generation < 1 {
			return false
		}
	}
	return true
}

func (r *RoutedUploads) UploadPreparation(ctx context.Context, owner, id string) (uploads.Work, error) {
	if !canonicalID(id) {
		return uploads.Work{}, fault.New("invalid_request")
	}
	var work uploads.Work
	err := r.owner(ctx, owner, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		var err error
		work, err = store.uploadPreparation(ctx, owner, id)
		if err != nil {
			return err
		}
		if !r.validPreparation(owner, id, work.Preparation) {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil {
		return uploads.Work{}, err
	}
	return work, nil
}

func (r *RoutedUploads) ProveUploadPreparation(ctx context.Context, owner, id string) (wire.Preparation, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if !canonicalID(id) {
		return wire.Preparation{}, fault.New("invalid_request")
	}
	status, err := r.status(ctx, owner)
	if err != nil {
		return wire.Preparation{}, err
	}
	var proof wire.Preparation
	err = r.owner(ctx, owner, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		work, err := store.uploadPreparation(ctx, owner, id)
		if err != nil {
			return err
		}
		if !r.validPreparation(owner, id, work.Preparation) {
			return fault.New("dependency_unavailable")
		}
		if err = refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		if err = requireOwnedUploadGraph(ctx, store.Pool, owner, work.Preparation.Fence.MemoryID); err != nil {
			return err
		}
		proof, err = store.ProveUploadPreparation(ctx, id, status)
		return err
	})
	if err != nil {
		return wire.Preparation{}, err
	}
	return proof, nil
}

func (r *RoutedUploads) AuthorizeUpload(ctx context.Context, snapshot access.Snapshot, owner, id string, write bool) (wire.Access, error) {
	if !canonicalID(id) {
		return wire.Access{}, fault.New("invalid_request")
	}
	owners, err := requestOwners(snapshot, []string{owner})
	if err != nil {
		return wire.Access{}, err
	}
	if len(owners) == 0 {
		return wire.Access{}, fault.New("resource_not_found")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var result wire.Access
	err = r.reads.withOwners(ctx, snapshot, owners, func(store *Store) error {
		work, err := store.uploadPreparation(ctx, owner, id)
		if err != nil {
			return err
		}
		if !r.validPreparation(owner, id, work.Preparation) {
			return fault.New("dependency_unavailable")
		}
		if err = requireOwnedUploadGraph(ctx, store.Pool, owner, work.Preparation.Fence.MemoryID); err != nil {
			return err
		}
		result, err = store.AuthorizeUpload(ctx, snapshot.Actor, id, write)
		return err
	})
	if err != nil {
		return wire.Access{}, err
	}
	return result, nil
}

func (r *RoutedUploads) CompleteUploadBinding(ctx context.Context, receipt wire.Prepared) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	f := receipt.Fence
	if attachment.ValidateFence(f) != nil || f.RecoveryEpoch != r.reads.router.Catalog().Epoch() || len(receipt.RequestHash) != 32 {
		return fault.New("invalid_request")
	}
	status, err := r.status(ctx, f.OwnerID)
	if err != nil {
		return err
	}
	if status.State == "ACTIVE" && !status.Provisioned {
		return fault.New("dependency_unavailable")
	}
	return r.owner(ctx, f.OwnerID, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		if err := refreshSubject(ctx, tx, status); err != nil {
			return err
		}
		if err := requireOwnedUploadGraph(ctx, store.Pool, f.OwnerID, f.MemoryID); err != nil {
			return err
		}
		return store.CompleteUploadBinding(ctx, receipt)
	})
}

func (r *RoutedUploads) RejectUpload(ctx context.Context, input wire.Preparation, code string) error {
	if !r.validPreparation(input.Fence.OwnerID, input.Fence.UploadID, input) {
		return fault.New("invalid_request")
	}
	return r.owner(ctx, input.Fence.OwnerID, func(ctx context.Context, store *Store, tx pgx.Tx) error {
		return store.RejectUpload(ctx, input, code)
	})
}

type ownerUploads struct {
	uploads *RoutedUploads
	owner   string
}

// ForOwner binds the complete three-method coordinator port, without opening
// SQL. Its methods finish their root before a Media RPC can begin.
func (r *RoutedUploads) ForOwner(owner string) (uploads.Repository, error) {
	if !canonicalID(owner) {
		return nil, fault.New("invalid_request")
	}
	return &ownerUploads{uploads: r, owner: owner}, nil
}
func (r *ownerUploads) UploadPreparation(ctx context.Context, id string) (uploads.Work, error) {
	return r.uploads.UploadPreparation(ctx, r.owner, id)
}
func (r *ownerUploads) CompleteUploadBinding(ctx context.Context, receipt wire.Prepared) error {
	if receipt.Fence.OwnerID != r.owner {
		return fault.New("state_conflict")
	}
	return r.uploads.CompleteUploadBinding(ctx, receipt)
}
func (r *ownerUploads) RejectUpload(ctx context.Context, input wire.Preparation, code string) error {
	if input.Fence.OwnerID != r.owner {
		return fault.New("state_conflict")
	}
	return r.uploads.RejectUpload(ctx, input, code)
}
