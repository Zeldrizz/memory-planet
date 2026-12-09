package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (r *RoutedRepository) withControl(ctx context.Context, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.router.WithControl(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return fn(ctx, &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()})
	}))
}

// The global permit commits before owner SQL begins. Failed or uncertain owner
// work keeps its charge, resolved by the original workflow or reconciliation.
func (r *RoutedRepository) ReserveArchive(ctx context.Context, q wire.ReservationRequest, status identity.AccountStatus) (wire.Reservation, error) {
	if err := archiveio.Validate(q.Workflow, r.router.Catalog().Epoch()); err != nil {
		return wire.Reservation{}, err
	}
	if q.Bytes < 1 || q.Bytes > archiveio.MaxBytes {
		return wire.Reservation{}, fault.New("payload_too_large")
	}
	if !upload.Active(status, q.OwnerID) || status.Generation != q.OwnerGeneration || status.Version < 1 {
		return wire.Reservation{}, fault.New("state_conflict")
	}
	var permit archivePermit
	if err := r.withControl(ctx, func(ctx context.Context, store *Store) error {
		var err error
		permit, err = store.reserveArchiveCapacity(ctx, q)
		return err
	}); err != nil {
		return wire.Reservation{}, err
	}
	if permit.ReservationRequest != q || permit.state != "HELD" || permit.charged != q.Bytes {
		return wire.Reservation{}, fault.New("dependency_unavailable")
	}
	return ownedResult(ctx, r, q.OwnerID, func(ctx context.Context, store *Store) (wire.Reservation, error) {
		if err := store.bindArchivePermit(ctx, permit); err != nil {
			return wire.Reservation{}, err
		}
		return store.ReserveArchive(ctx, q, status)
	})
}

var _ archiveio.Repository = (*RoutedRepository)(nil)
