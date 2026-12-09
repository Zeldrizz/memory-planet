package postgres

import (
	"context"

	"memoryplanet/media/internal/storage"
)

// The S3 continuation token is installation-wide metadata. It belongs only to
// the declared control primary, never to an owner-selected or fallback pool.
func (r *RoutedRepository) ClaimInventory(ctx context.Context, kind string) (*storage.InventoryPage, error) {
	var page *storage.InventoryPage
	err := r.withControl(ctx, func(ctx context.Context, store *Store) error {
		var err error
		page, err = store.ClaimInventory(ctx, kind)
		return err
	})
	if err != nil {
		return nil, err
	}
	return page, nil
}

func (r *RoutedRepository) StoreInventoryPage(ctx context.Context, page storage.InventoryPage, items []storage.InventoryItem, next string) error {
	return r.withControl(ctx, func(ctx context.Context, store *Store) error {
		return store.StoreInventoryPage(ctx, page, items, next)
	})
}

func (r *RoutedRepository) AdvanceInventoryItem(ctx context.Context, page storage.InventoryPage) error {
	return r.withControl(ctx, func(ctx context.Context, store *Store) error {
		return store.AdvanceInventoryItem(ctx, page)
	})
}

func (r *RoutedRepository) AdvanceInventory(ctx context.Context, page storage.InventoryPage, next string) error {
	return r.withControl(ctx, func(ctx context.Context, store *Store) error {
		return store.AdvanceInventory(ctx, page, next)
	})
}

var _ storage.InventoryPages = (*RoutedRepository)(nil)
