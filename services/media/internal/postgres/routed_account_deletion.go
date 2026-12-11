package postgres

import (
	"context"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/deletion"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (r *RoutedRepository) FenceAccount(ctx context.Context, command wire.DeleteCommand, status wire.AccountStatus) (wire.DeleteReceipt, error) {
	if !deletion.ValidCommand(command, r.router.Catalog().Epoch()) || status.ID != command.OwnerID {
		return wire.DeleteReceipt{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, command.OwnerID, func(ctx context.Context, store *Store) (wire.DeleteReceipt, error) {
		return store.FenceAccount(ctx, command, status)
	})
}

func (r *RoutedRepository) AdmitAccountCleanup(ctx context.Context, proof wire.DeleteProof) error {
	if !deletion.ValidProof(proof, r.router.Catalog().Epoch()) {
		return fault.New("invalid_request")
	}
	return r.withOwner(ctx, proof.Command.OwnerID, func(ctx context.Context, store *Store) error { return store.AdmitAccountCleanup(ctx, proof) })
}

func (r *RoutedRepository) PlanAccountCleanup(ctx context.Context, job jobs.Job) (deletion.CleanupPlan, error) {
	if job.Kind != "ACCOUNT_CLEANUP" {
		return deletion.CleanupPlan{}, fault.New("invalid_request")
	}
	return ownedJobResult(ctx, r, job, func(ctx context.Context, store *Store) (deletion.CleanupPlan, error) {
		return store.PlanAccountCleanup(ctx, job)
	})
}

func (r *RoutedRepository) FinishAccountCleanup(ctx context.Context, job jobs.Job) (bool, error) {
	if job.Kind != "ACCOUNT_CLEANUP" {
		return false, fault.New("invalid_request")
	}
	return ownedJobResult(ctx, r, job, func(ctx context.Context, store *Store) (bool, error) {
		return store.FinishAccountCleanup(ctx, job)
	})
}

func (r *RoutedRepository) ConfirmAccountBlobDeleted(ctx context.Context, job jobs.Job, claim storage.DeleteClaim) error {
	if job.Kind != "ACCOUNT_CLEANUP" || job.OwnerID != claim.OwnerID || !validDeleteClaim(claim, r.router.Catalog().Epoch()) {
		return fault.New("invalid_request")
	}
	// The generic absence receipt and the workflow receipt share this outer
	// owner transaction. A lost lease cannot release bytes through a savepoint.
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.ConfirmAccountBlobDeleted(ctx, job, claim) })
}

var _ deletion.Repository = (*RoutedRepository)(nil)
var _ deletion.CleanupRepository = (*RoutedRepository)(nil)
