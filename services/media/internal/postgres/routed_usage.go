package postgres

import (
	"context"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/media/internal/usage"
)

func (r *RoutedRepository) UsageSnapshot(ctx context.Context, status identity.AccountStatus) (wire.Snapshot, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (wire.Snapshot, error) {
		return store.UsageSnapshot(ctx, status)
	})
}

func (r *RoutedRepository) UsageForMemories(ctx context.Context, status identity.AccountStatus, revision int64, ids []string) (int64, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (int64, error) {
		return store.UsageForMemories(ctx, status, revision, ids)
	})
}

var _ usage.Repository = (*RoutedRepository)(nil)
