package postgres

import (
	"context"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
)

func (r *RoutedRepository) ApplyImport(
	ctx context.Context,
	c workflow.Command,
	status identity.AccountStatus,
	id string,
) error {
	return r.withOwner(ctx, c.OwnerID, func(ctx context.Context, store *Store) error {
		return store.ApplyImport(ctx, c, status, id)
	})
}

func (r *RoutedRepository) ImportLibrarySnapshot(ctx context.Context, j workflow.Lease) (format.Library, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (format.Library, error) {
		return store.ImportLibrarySnapshot(ctx, j)
	})
}

func (r *RoutedRepository) ImportApplyPage(ctx context.Context, j workflow.Lease, after int64) ([]format.Item, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) ([]format.Item, error) {
		return store.ImportApplyPage(ctx, j, after)
	})
}

func (r *RoutedRepository) ImportItemApplied(ctx context.Context, j workflow.Lease, key string) (bool, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (bool, error) {
		return store.ImportItemApplied(ctx, j, key)
	})
}

func (r *RoutedRepository) ImportMemoryMapped(
	ctx context.Context,
	j workflow.Lease,
	key string,
	receipt wire.ImportMemoryReceipt,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportMemoryMapped(ctx, j, key, receipt)
	})
}

func (r *RoutedRepository) ImportFileDelivered(
	ctx context.Context,
	j workflow.Lease,
	itemKey, fileKey string,
) (bool, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (bool, error) {
		return store.ImportFileDelivered(ctx, j, itemKey, fileKey)
	})
}

func (r *RoutedRepository) ImportFileMapped(
	ctx context.Context,
	j workflow.Lease,
	itemKey, fileKey string,
	preparation uploads.Preparation,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportFileMapped(ctx, j, itemKey, fileKey, preparation)
	})
}

func (r *RoutedRepository) ImportFileStored(
	ctx context.Context,
	j workflow.Lease,
	itemKey, fileKey, uploadID, assetID string,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportFileStored(ctx, j, itemKey, fileKey, uploadID, assetID)
	})
}

func (r *RoutedRepository) ImportItemFinished(
	ctx context.Context,
	j workflow.Lease,
	key, code string,
	ordinal int64,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportItemFinished(ctx, j, key, code, ordinal)
	})
}

func (r *RoutedRepository) ImportApplyFinished(ctx context.Context, j workflow.Lease) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportApplyFinished(ctx, j)
	})
}

func (r *RoutedRepository) ImportRetained(ctx context.Context, j workflow.Lease, receipt wire.CloseReceipt) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportRetained(ctx, j, receipt)
	})
}

func (r *RoutedRepository) ImportScratchBytes(ctx context.Context, j workflow.Lease) (int64, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (int64, error) {
		return store.ImportScratchBytes(ctx, j)
	})
}
