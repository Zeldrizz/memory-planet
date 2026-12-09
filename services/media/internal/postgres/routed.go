package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedRepository selects one authoritative primary from the storage owner.
// A resource ID is never searched across primaries. Peer calls and object I/O
// belong to application services, outside these short SQL roots.
type RoutedRepository struct{ router *shards.Router }

func NewRoutedRepository(router *shards.Router) (*RoutedRepository, error) {
	if router == nil || router.Catalog() == nil || router.Catalog().Service() != "media" {
		return nil, errors.New("Media router required")
	}
	return &RoutedRepository{router: router}, nil
}

func routedError(err error) error {
	var connect *pgconn.ConnectError
	var network net.Error
	if errors.Is(err, shards.ErrRouteUnavailable) || errors.Is(err, shards.ErrBusy) || errors.Is(err, io.EOF) || errors.As(err, &connect) || errors.As(err, &network) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return Translate(err)
}

func (r *RoutedRepository) withOwner(ctx context.Context, owner string, fn func(context.Context, *Store) error) error {
	if !upload.ValidID(owner) {
		return fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		local := &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}
		return local.InTx(ctx, func(tx pgx.Tx) error { return fn(ctx, &Store{Pool: tx, Epoch: local.Epoch}) })
	}))
}

// The result leaves the adapter only after the outer routing transaction has
// committed. A failed or uncertain COMMIT cannot expose a successful receipt.
func ownedResult[T any](ctx context.Context, r *RoutedRepository, owner string, fn func(context.Context, *Store) (T, error)) (T, error) {
	var result T
	err := r.withOwner(ctx, owner, func(ctx context.Context, store *Store) error {
		var err error
		result, err = fn(ctx, store)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}
