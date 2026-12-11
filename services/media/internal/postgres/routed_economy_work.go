package postgres

import (
	"context"

	wire "memoryplanet/contracts/economy"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/securetoken"
)

func (r *RoutedRepository) EconomyWork(ctx context.Context, job jobs.Job) (*economy.Work, error) {
	if job.Kind != "MEDIA_ECONOMY" {
		return nil, fault.New("invalid_request")
	}
	return ownedJobResult(ctx, r, job, func(ctx context.Context, store *Store) (*economy.Work, error) {
		return store.EconomyWork(ctx, job)
	})
}

func (r *RoutedRepository) BeginEconomyApply(ctx context.Context, job jobs.Job) error {
	if job.Kind != "MEDIA_ECONOMY" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.BeginEconomyApply(ctx, job) })
}

func (r *RoutedRepository) FailEconomy(ctx context.Context, job jobs.Job, code string) error {
	if job.Kind != "MEDIA_ECONOMY" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error { return store.FailEconomy(ctx, job, code) })
}

func (r *RoutedRepository) FinishEconomyApply(ctx context.Context, job jobs.Job, approval wire.Approval, keys securetoken.Keyring) error {
	if job.Kind != "MEDIA_ECONOMY" {
		return fault.New("invalid_request")
	}
	return r.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		return store.FinishEconomyApply(ctx, job, approval, keys)
	})
}

func (r *RoutedRepository) RetainedForDeletion(ctx context.Context, claim storage.DeleteClaim) ([]economy.Copy, bool, error) {
	if !validDeleteClaim(claim, r.router.Catalog().Epoch()) {
		return nil, false, fault.New("invalid_request")
	}
	type verification struct {
		copies   []economy.Copy
		required bool
	}
	out, err := ownedResult(ctx, r, claim.OwnerID, func(ctx context.Context, store *Store) (verification, error) {
		copies, required, err := store.RetainedForDeletion(ctx, claim)
		return verification{copies: copies, required: required}, err
	})
	return out.copies, out.required, err
}

var _ economy.Repository = (*RoutedRepository)(nil)
var _ economy.SafetyRepository = (*RoutedRepository)(nil)
