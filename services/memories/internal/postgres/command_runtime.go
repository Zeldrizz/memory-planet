package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

// Both durable command protocols use the same owner guards, dependencies and
// bounded SQL roots. Their decision records and recovery loops remain separate.
type commandRuntime struct {
	router  *shards.Router
	reads   *RoutedReads
	access  access.Service
	keys    security.Keyring
	scanner *shards.QueueScanner
}

func newCommandRuntime(router *shards.Router, source access.Service, keys security.Keyring) (*commandRuntime, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if source.Directory == nil {
		return nil, errors.New("fresh Identity authority required")
	}
	if _, err = keys.Key(keys.Current); err != nil {
		return nil, err
	}
	scanner, err := shards.NewQueueScanner(router)
	if err != nil {
		return nil, err
	}
	return &commandRuntime{router: router, reads: reads, access: source, keys: keys, scanner: scanner}, nil
}

func (r *commandRuntime) owner(ctx context.Context, owner string, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return routedError(r.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return fn(ctx, &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()})
	}))
}
