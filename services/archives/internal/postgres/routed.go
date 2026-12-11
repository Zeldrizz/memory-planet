package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedRepository keeps private workflows and their receipts on the explicit
// owner's current primary. Peer calls and archive streams use application ports
// after these bounded SQL roots have closed.
type RoutedRepository struct {
	router         *shards.Router
	work, expiries *shards.QueueScanner
}

func NewRoutedRepository(router *shards.Router) (*RoutedRepository, error) {
	if router == nil || router.Catalog() == nil || router.Catalog().Service() != "archives" {
		return nil, errors.New("Archives router required")
	}
	work, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	expiries, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &RoutedRepository{router: router, work: work, expiries: expiries}, nil
}

func routedError(err error) error {
	if errors.Is(err, shards.ErrRouteUnavailable) || errors.Is(err, shards.ErrBusy) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return Translate(err)
}

func (r *RoutedRepository) withOwner(ctx context.Context, owner string, fn func(context.Context, *Store) error) error {
	if !workflow.ValidID(owner) {
		return fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		local := &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}
		return local.InTx(ctx, func(tx pgx.Tx) error {
			return fn(ctx, &Store{Pool: tx, Epoch: local.Epoch})
		})
	}))
}

// Provisional SQL data never leaves this adapter if the outer routing COMMIT
// failed or its acknowledgement is unknown. A caller may replay an idempotent
// command later; the adapter does not replay a possibly committed transaction.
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

// A valid lease denotes accepted background work. Only a rejected connection
// admission may be retried, within this same SQL root budget. No SQL or an
// entire export/import phase is replayed here.
func (r *RoutedRepository) withLease(ctx context.Context, lease workflow.Lease, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return shards.RetryAdmission(ctx, func(ctx context.Context) error {
		return r.withOwner(ctx, lease.OwnerID, fn)
	})
}

func leasedResult[T any](ctx context.Context, r *RoutedRepository, lease workflow.Lease, fn func(context.Context, *Store) (T, error)) (T, error) {
	var result T
	err := r.withLease(ctx, lease, func(ctx context.Context, store *Store) error {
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
