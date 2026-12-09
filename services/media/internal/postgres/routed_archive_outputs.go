package postgres

import (
	"context"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

// Archive data stays on its explicit storage owner's authoritative primary.
// A workflow ID never triggers a search on unrelated primaries.
func (r *RoutedRepository) AllocateArchiveOutput(ctx context.Context, q wire.OutputRequest, status identity.AccountStatus) (wire.Output, error) {
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (wire.Output, error) {
		return store.AllocateArchiveOutput(ctx, q, status)
	})
}

func (r *RoutedRepository) BeginArchiveWrite(ctx context.Context, w wire.Workflow, id string, size int64, status identity.AccountStatus) (archiveio.Write, error) {
	return ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) (archiveio.Write, error) {
		return store.BeginArchiveWrite(ctx, w, id, size, status)
	})
}

func (r *RoutedRepository) PublishArchiveOutput(ctx context.Context, w archiveio.Write, status identity.AccountStatus) (wire.Output, error) {
	return ownedResult(ctx, r, w.Workflow.OwnerID, func(ctx context.Context, store *Store) (wire.Output, error) {
		return store.PublishArchiveOutput(ctx, w, status)
	})
}

func (r *RoutedRepository) ArchiveDownload(ctx context.Context, w wire.Workflow, id string, status identity.AccountStatus) (processing.Content, error) {
	return ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) (processing.Content, error) {
		return store.ArchiveDownload(ctx, w, id, status)
	})
}

func (r *RoutedRepository) ArchiveGarbage(ctx context.Context, w wire.Workflow) ([]string, error) {
	return ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) ([]string, error) {
		return store.ArchiveGarbage(ctx, w)
	})
}

func (r *RoutedRepository) RetainArchive(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (wire.CloseReceipt, error) {
	return ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) (wire.CloseReceipt, error) {
		return store.RetainArchive(ctx, w, status)
	})
}

func (r *RoutedRepository) CloseArchive(ctx context.Context, w wire.Workflow, status identity.AccountStatus) (wire.CloseReceipt, error) {
	receipt, err := ownedResult(ctx, r, w.OwnerID, func(ctx context.Context, store *Store) (wire.CloseReceipt, error) {
		return store.CloseArchive(ctx, w, status)
	})
	if err != nil {
		return wire.CloseReceipt{}, err
	}
	if r.router.Catalog().ControlShard() != "" {
		if receipt.Workflow != w || !receipt.Closed {
			return wire.CloseReceipt{}, fault.New("dependency_unavailable")
		}
		if err := r.withControl(ctx, func(ctx context.Context, store *Store) error {
			return store.closeArchiveCapacity(ctx, w, receipt.Complete)
		}); err != nil {
			return wire.CloseReceipt{}, err
		}
	}
	return receipt, nil
}

func (r *RoutedRepository) EstimateArchive(ctx context.Context, q wire.EstimateRequest, status identity.AccountStatus) (wire.Estimate, error) {
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (wire.Estimate, error) {
		return store.EstimateArchive(ctx, q, status)
	})
}

func (r *RoutedRepository) ResolveArchiveSource(ctx context.Context, q wire.SourceRequest, status identity.AccountStatus) (wire.Source, error) {
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (wire.Source, error) {
		return store.ResolveArchiveSource(ctx, q, status)
	})
}

func (r *RoutedRepository) ArchiveSourceContent(ctx context.Context, q wire.SourceQuery, status identity.AccountStatus) (archiveio.Content, error) {
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (archiveio.Content, error) {
		return store.ArchiveSourceContent(ctx, q, status)
	})
}

func (r *RoutedRepository) FinishArchiveWrite(ctx context.Context, w archiveio.Write, settled bool) error {
	return r.withOwner(ctx, w.Workflow.OwnerID, func(ctx context.Context, store *Store) error {
		return store.FinishArchiveWrite(ctx, w, settled)
	})
}
