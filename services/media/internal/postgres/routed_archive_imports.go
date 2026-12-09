package postgres

import (
	"context"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// Temporary import sources and the ordinary content quota use different
// ledgers, but both are selected by the same immutable storage owner.
func (r *RoutedRepository) PrepareImportSource(ctx context.Context, q wire.ImportSourceRequest, status identity.AccountStatus) (processing.Upload, error) {
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.PrepareImportSource(ctx, q, status)
	})
}

func (r *RoutedRepository) ImportSourceUpload(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (processing.Upload, error) {
	return ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) (processing.Upload, error) {
		return store.ImportSourceUpload(ctx, w, status)
	})
}

func (r *RoutedRepository) ImportSourceContent(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (processing.Content, error) {
	return ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) (processing.Content, error) {
		return store.ImportSourceContent(ctx, w, status)
	})
}

func (r *RoutedRepository) ReserveImportItem(ctx context.Context, q wire.ImportBudgetRequest, status identity.AccountStatus) (wire.ImportBudgetReceipt, error) {
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (wire.ImportBudgetReceipt, error) {
		return store.ReserveImportItem(ctx, q, status)
	})
}

func (r *RoutedRepository) BeginImportFileWrite(ctx context.Context, in uploads.Preparation, attempt string, size int64, status identity.AccountStatus) (archiveio.FileWrite, error) {
	return ownedResult(ctx, r, in.Fence.OwnerID, func(ctx context.Context, store *Store) (archiveio.FileWrite, error) {
		return store.BeginImportFileWrite(ctx, in, attempt, size, status)
	})
}

func (r *RoutedRepository) PublishImportFile(ctx context.Context, w archiveio.FileWrite, status identity.AccountStatus) (archiveio.FileReceipt, error) {
	return ownedResult(ctx, r, w.Preparation.Fence.OwnerID, func(ctx context.Context, store *Store) (archiveio.FileReceipt, error) {
		return store.PublishImportFile(ctx, w, status)
	})
}

func (r *RoutedRepository) FinishImportFileWrite(ctx context.Context, w archiveio.FileWrite, settled bool) error {
	return r.withOwner(ctx, w.Workflow.OwnerID, func(ctx context.Context, store *Store) error {
		return store.FinishImportFileWrite(ctx, w, settled)
	})
}

func (r *RoutedRepository) ResumeImport(ctx context.Context, w wire.Workflow, status identity.AccountStatus) error {
	return r.withOwner(ctx, w.OwnerID, func(ctx context.Context, store *Store) error {
		return store.ResumeImport(ctx, w, status)
	})
}

func (r *RoutedRepository) ImportWorkflow(ctx context.Context, owner, id string) (*wire.Workflow, error) {
	if !upload.ValidID(id) {
		return nil, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (*wire.Workflow, error) {
		return store.ImportWorkflow(ctx, owner, id)
	})
}

var _ archiveio.ImportRepository = (*RoutedRepository)(nil)
var _ archiveio.FileRepository = (*RoutedRepository)(nil)
var _ archiveio.BudgetRepository = (*RoutedRepository)(nil)
