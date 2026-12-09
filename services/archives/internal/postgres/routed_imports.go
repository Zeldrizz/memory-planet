package postgres

import (
	"context"
	"encoding/json"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
)

func (r *RoutedRepository) BeginImport(
	ctx context.Context,
	c workflow.Command,
	in uploads.Input,
	status identity.AccountStatus,
) (workflow.Record, error) {
	return ownedResult(ctx, r, c.OwnerID, func(ctx context.Context, store *Store) (workflow.Record, error) {
		return store.BeginImport(ctx, c, in, status)
	})
}

func (r *RoutedRepository) ImportPreparation(ctx context.Context, j workflow.Lease) (wire.ImportSourceRequest, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (wire.ImportSourceRequest, error) {
		return store.ImportPreparation(ctx, j)
	})
}

func (r *RoutedRepository) ImportReserved(ctx context.Context, j workflow.Lease, receipt wire.Reservation) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportReserved(ctx, j, receipt)
	})
}

func (r *RoutedRepository) ImportPrepared(ctx context.Context, j workflow.Lease, upload uploads.Public) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportPrepared(ctx, j, upload)
	})
}

func (r *RoutedRepository) ImportUploaded(ctx context.Context, j workflow.Lease, upload uploads.Public) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportUploaded(ctx, j, upload)
	})
}

func (r *RoutedRepository) StageImportPage(
	ctx context.Context,
	j workflow.Lease,
	items []format.Item,
	after int64,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.StageImportPage(ctx, j, items, after)
	})
}

func (r *RoutedRepository) ImportValidated(
	ctx context.Context,
	j workflow.Lease,
	report format.Report,
	library format.Library,
	status identity.AccountStatus,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.ImportValidated(ctx, j, report, library, status)
	})
}

func (r *RoutedRepository) ImportStatus(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
) (json.RawMessage, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (json.RawMessage, error) {
		return store.ImportStatus(ctx, status, id)
	})
}

func (r *RoutedRepository) ImportList(ctx context.Context, status identity.AccountStatus) ([]json.RawMessage, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) ([]json.RawMessage, error) {
		return store.ImportList(ctx, status)
	})
}

func (r *RoutedRepository) ImportItems(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
	after int64,
) (map[string]any, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (map[string]any, error) {
		return store.ImportItems(ctx, status, id, after)
	})
}

func (r *RoutedRepository) ImportForUpload(
	ctx context.Context,
	status identity.AccountStatus,
	uploadID string,
) (string, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (string, error) {
		return store.ImportForUpload(ctx, status, uploadID)
	})
}

func (r *RoutedRepository) RenewImport(
	ctx context.Context,
	c workflow.Command,
	status identity.AccountStatus,
	id string,
	source uploads.Public,
) error {
	return r.withOwner(ctx, c.OwnerID, func(ctx context.Context, store *Store) error {
		return store.RenewImport(ctx, c, status, id, source)
	})
}

func (r *RoutedRepository) CancelImport(
	ctx context.Context,
	c workflow.Command,
	status identity.AccountStatus,
	id string,
) (workflow.Record, error) {
	return ownedResult(ctx, r, c.OwnerID, func(ctx context.Context, store *Store) (workflow.Record, error) {
		return store.CancelImport(ctx, c, status, id)
	})
}
