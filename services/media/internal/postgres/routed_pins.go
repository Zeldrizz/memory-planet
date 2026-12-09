package postgres

import (
	"context"

	"memoryplanet/media/internal/storage"
)

// Workflow authority is checked by the application before SQL; the durable pin
// remains scoped to its explicit owner even when its workflow has finished.
func (r *RoutedRepository) PinBlobs(ctx context.Context, pin storage.Pin) error {
	if _, _, err := pin.Canonical(r.router.Catalog().Epoch()); err != nil {
		return err
	}
	return r.withOwner(ctx, pin.OwnerID, func(ctx context.Context, store *Store) error { return store.PinBlobs(ctx, pin) })
}

func (r *RoutedRepository) ReleasePin(ctx context.Context, pin storage.Pin) error {
	if _, _, err := pin.Canonical(r.router.Catalog().Epoch()); err != nil {
		return err
	}
	return r.withOwner(ctx, pin.OwnerID, func(ctx context.Context, store *Store) error { return store.ReleasePin(ctx, pin) })
}
