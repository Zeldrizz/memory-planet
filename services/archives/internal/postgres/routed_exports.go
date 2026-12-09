package postgres

import (
	"context"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
)

func (r *RoutedRepository) BuildSnapshot(ctx context.Context, j workflow.Lease) (wire.Snapshot, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (wire.Snapshot, error) {
		return store.BuildSnapshot(ctx, j)
	})
}

func (r *RoutedRepository) ExportPage(ctx context.Context, j workflow.Lease, after int64) (wire.SnapshotPage, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (wire.SnapshotPage, error) {
		return store.ExportPage(ctx, j, after)
	})
}

func (r *RoutedRepository) Heartbeat(ctx context.Context, j workflow.Lease) (bool, error) {
	return leasedResult(ctx, r, j, func(ctx context.Context, store *Store) (bool, error) {
		return store.Heartbeat(ctx, j)
	})
}

func (r *RoutedRepository) Published(
	ctx context.Context,
	j workflow.Lease,
	output wire.Output,
	counts map[string]int64,
	status identity.AccountStatus,
) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.Published(ctx, j, output, counts, status)
	})
}

func (r *RoutedRepository) Retained(ctx context.Context, j workflow.Lease, media, memories wire.CloseReceipt) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.Retained(ctx, j, media, memories)
	})
}

func (r *RoutedRepository) Status(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
) (workflow.Status, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (workflow.Status, error) {
		return store.Status(ctx, status, id)
	})
}

func (r *RoutedRepository) ExportList(ctx context.Context, status identity.AccountStatus) ([]workflow.Status, error) {
	return ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) ([]workflow.Status, error) {
		return store.ExportList(ctx, status)
	})
}

func (r *RoutedRepository) Download(ctx context.Context, status identity.AccountStatus, id string) (wire.Workflow, wire.Output, error) {
	type download struct {
		workflow wire.Workflow
		output   wire.Output
	}
	result, err := ownedResult(ctx, r, status.ID, func(ctx context.Context, store *Store) (download, error) {
		binding, output, err := store.Download(ctx, status, id)
		return download{workflow: binding, output: output}, err
	})
	return result.workflow, result.output, err
}
