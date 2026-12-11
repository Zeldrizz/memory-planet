package postgres

import (
	"context"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (r *RoutedRepository) BeginExport(
	ctx context.Context,
	command workflow.Command,
	status identity.AccountStatus,
) (workflow.Record, error) {
	return ownedResult(ctx, r, command.OwnerID, func(ctx context.Context, store *Store) (workflow.Record, error) {
		return store.BeginExport(ctx, command, status)
	})
}

func (r *RoutedRepository) Workflow(ctx context.Context, ref workflow.Reference) (workflow.Record, error) {
	if !ref.Valid() {
		return workflow.Record{}, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, ref.OwnerID, func(ctx context.Context, store *Store) (workflow.Record, error) {
		return store.Workflow(ctx, ref)
	})
}

func (r *RoutedRepository) Proof(ctx context.Context, owner, id string) (wire.Proof, error) {
	return ownedResult(ctx, r, owner, func(ctx context.Context, store *Store) (wire.Proof, error) {
		return store.Proof(ctx, owner, id)
	})
}

func (r *RoutedRepository) Claim(ctx context.Context, ref workflow.Reference) (*workflow.Lease, error) {
	if !ref.Valid() {
		return nil, fault.New("invalid_request")
	}
	return ownedResult(ctx, r, ref.OwnerID, func(ctx context.Context, store *Store) (*workflow.Lease, error) {
		return store.Claim(ctx, ref)
	})
}

func (r *RoutedRepository) SnapshotSaved(ctx context.Context, j workflow.Lease, snapshot wire.Snapshot) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.SnapshotSaved(ctx, j, snapshot)
	})
}

func (r *RoutedRepository) PageSaved(ctx context.Context, j workflow.Lease, page wire.SnapshotPage, bytes int64) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.PageSaved(ctx, j, page, bytes)
	})
}

func (r *RoutedRepository) Admitted(ctx context.Context, j workflow.Lease, receipt wire.Reservation) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.Admitted(ctx, j, receipt)
	})
}

func (r *RoutedRepository) Retry(ctx context.Context, j workflow.Lease, code string) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.Retry(ctx, j, code)
	})
}

func (r *RoutedRepository) Fail(ctx context.Context, j workflow.Lease, code string) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.Fail(ctx, j, code)
	})
}

func (r *RoutedRepository) Closed(ctx context.Context, j workflow.Lease, media, memories wire.CloseReceipt) error {
	return r.withLease(ctx, j, func(ctx context.Context, store *Store) error {
		return store.Closed(ctx, j, media, memories)
	})
}
