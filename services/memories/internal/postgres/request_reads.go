package postgres

import (
	"context"

	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

func (r *RequestRepository) Memory(ctx context.Context, actor, id string) (memory.Record, error) {
	if err := r.actor(actor); err != nil {
		return memory.Record{}, err
	}
	return r.root.reads.Memory(ctx, r.snapshot, r.owner, id)
}

func (r *RequestRepository) ListMemories(ctx context.Context, actor string, filter memory.Filter, limit int, cursor string, keys security.Keyring) (memory.Page, error) {
	if err := r.actor(actor); err != nil {
		return memory.Page{}, err
	}
	return r.root.reads.ListMemories(ctx, r.snapshot, r.candidates, filter, limit, cursor, keys)
}

func (r *RequestRepository) ListMemoryActivity(ctx context.Context, actor, id string, limit int, cursor string, keys security.Keyring) (paging.Page[memory.Activity], error) {
	if err := r.actor(actor); err != nil {
		return paging.Page[memory.Activity]{}, err
	}
	return r.root.activity.ListMemoryActivity(ctx, actor, r.owner, id, limit, cursor, keys)
}

func (r *RequestRepository) PrivacyOperation(ctx context.Context, actor, id string) (map[string]any, error) {
	if err := r.actor(actor); err != nil {
		return nil, err
	}
	return r.root.reads.PrivacyOperation(ctx, r.snapshot, id)
}

func (r *RequestRepository) Library(ctx context.Context, actor string, kind library.Kind, id string) ([]library.Node, error) {
	if err := r.actor(actor); err != nil {
		return nil, err
	}
	return r.root.reads.Library(ctx, r.snapshot, r.owner, kind, id)
}

func (r *RequestRepository) ListLibrary(ctx context.Context, actor string, kind library.Kind, shared bool, limit int, cursor string, keys security.Keyring) (paging.Page[library.Node], error) {
	if err := r.actor(actor); err != nil {
		return paging.Page[library.Node]{}, err
	}
	owners := r.candidates
	if !shared {
		owners = []string{actor}
	}
	return r.root.reads.ListLibrary(ctx, r.snapshot, owners, kind, shared, limit, cursor, keys)
}

func (r *RequestRepository) MapMemories(ctx context.Context, actor string, filter memory.Filter, bounds memory.Bounds, zoom float64, keys security.Keyring) ([]memory.MapItem, error) {
	if err := r.actor(actor); err != nil {
		return nil, err
	}
	return r.root.reads.MapMemories(ctx, r.snapshot, r.candidates, filter, bounds, zoom, keys)
}

func (r *RequestRepository) ExpandCluster(ctx context.Context, actor, token, cursor string, limit int, keys security.Keyring) (memory.Page, error) {
	if err := r.actor(actor); err != nil {
		return memory.Page{}, err
	}
	return r.root.reads.ExpandCluster(ctx, r.snapshot, r.candidates, token, cursor, limit, keys)
}

func (r *RequestRepository) ClusterPreviews(ctx context.Context, actor, token, cursor string, limit int, keys security.Keyring) (memory.PreviewPage, error) {
	if err := r.actor(actor); err != nil {
		return memory.PreviewPage{}, err
	}
	return r.root.reads.ClusterPreviews(ctx, r.snapshot, r.candidates, token, cursor, limit, keys)
}

func (r *RequestRepository) ListMemoryFilters(ctx context.Context, actor string, limit int, cursor string, keys security.Keyring) (paging.Page[memory.Facet], error) {
	if err := r.actor(actor); err != nil {
		return paging.Page[memory.Facet]{}, err
	}
	return r.root.reads.ListMemoryFilters(ctx, r.snapshot, r.candidates, limit, cursor, keys)
}
