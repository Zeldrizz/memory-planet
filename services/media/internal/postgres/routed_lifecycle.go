package postgres

import (
	"context"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/media/internal/cancellation"
	"memoryplanet/media/internal/storage"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (r *RoutedRepository) ApplyAction(ctx context.Context, action wire.Action) (wire.ActionReceipt, error) {
	if err := attachment.Validate(action, r.router.Catalog().Epoch()); err != nil {
		return wire.ActionReceipt{}, err
	}
	return ownedResult(ctx, r, action.Fence.OwnerID, func(ctx context.Context, store *Store) (wire.ActionReceipt, error) {
		return store.ApplyAction(ctx, action)
	})
}

func (r *RoutedRepository) Cancellation(ctx context.Context, owner, id string) (wire.Action, error) {
	if !upload.ValidID(id) {
		return wire.Action{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.Action, error) {
		return store.Cancellation(ctx, owner, id)
	})
}

func (r *RoutedRepository) BeginCancellation(ctx context.Context, status identity.AccountStatus, proof uploads.Access, key string) (wire.Action, error) {
	// Archive source uploads have their own workflow cancellation protocol.
	if proof.Archive != nil || !validTransfer(status, proof) {
		return wire.Action{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, proof.Fence.OwnerID, func(ctx context.Context, store *Store) (wire.Action, error) {
		return store.BeginCancellation(ctx, status, proof, key)
	})
}

func (r *RoutedRepository) PlanCleanup(ctx context.Context, job jobs.Job) (storage.CleanupPlan, error) {
	if job.Kind != "ATTACHMENT_CLEANUP" {
		return storage.CleanupPlan{}, fault.New("invalid_request")
	}
	return ownedJobResult(ctx, r, job, func(ctx context.Context, store *Store) (storage.CleanupPlan, error) {
		return store.PlanCleanup(ctx, job)
	})
}

func (r *RoutedRepository) CompleteCleanup(ctx context.Context, job jobs.Job) error {
	if job.Kind != "ATTACHMENT_CLEANUP" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.CompleteCleanup(ctx, job) })
}

func (r *RoutedRepository) ActionReceipt(ctx context.Context, owner, id string) (wire.ActionReceipt, error) {
	if !upload.ValidID(id) {
		return wire.ActionReceipt{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.ActionReceipt, error) {
		return store.ActionReceipt(ctx, owner, id)
	})
}

func (r *RoutedRepository) ClaimBlobDelete(ctx context.Context, owner, id string) (storage.DeleteClaim, error) {
	if !upload.ValidID(id) {
		return storage.DeleteClaim{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (storage.DeleteClaim, error) {
		return store.ClaimBlobDelete(ctx, owner, id)
	})
}

func validDeleteClaim(claim storage.DeleteClaim, epoch string) bool {
	return upload.ValidID(claim.BlobID) && upload.ValidID(claim.Token) && claim.Key != "" && claim.Bytes >= 0 && claim.Epoch == epoch
}

func (r *RoutedRepository) ConfirmBlobDeleted(ctx context.Context, claim storage.DeleteClaim) error {
	if !validDeleteClaim(claim, r.router.Catalog().Epoch()) {
		return fault.New("invalid_request")
	}
	return r.withOwner(ctx, claim.OwnerID, func(ctx context.Context, store *Store) error { return store.ConfirmBlobDeleted(ctx, claim) })
}

var _ attachment.Repository = (*RoutedRepository)(nil)
var _ cancellation.Repository = (*RoutedRepository)(nil)
var _ storage.CleanupRepository = (*RoutedRepository)(nil)
