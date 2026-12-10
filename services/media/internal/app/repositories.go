// Package app composes the Media runtime. All SQL paths share one guarded
// router; no default database or automatic feature initialization is available.
package app

import (
	"context"
	"errors"

	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/events"
	"memoryplanet/platform/shards"
)

type Repositories struct {
	Router      *shards.Router
	Owner       *postgres.RoutedRepository
	Jobs        *postgres.RoutedJobs
	Repairs     *postgres.RoutedRepairs
	Replication *postgres.RoutedReplication
	Inventory   *postgres.RoutedInventory
	Outbox      *events.RoutedOutbox
}

func OpenRepositories(ctx context.Context, cfg config.Config) (*Repositories, error) {
	catalog, directory, err := shards.Load(cfg.ShardCatalogFile)
	if err != nil {
		return nil, err
	}
	if catalog.Service() != "media" || catalog.Epoch() != cfg.Epoch || cfg.DSN != "" {
		return nil, errors.New("Media shard catalogue lineage mismatch")
	}
	options := cfg.ShardOptions
	// Callers cannot opt out of the service-specific activation fence.
	options.TransactionGuard, err = postgres.RuntimeGuard(catalog)
	if err != nil {
		return nil, err
	}
	router, err := shards.Open(ctx, catalog, directory, options)
	if err != nil {
		return nil, err
	}
	r := &Repositories{Router: router}
	complete := false
	defer func() {
		if !complete {
			router.Close()
		}
	}()
	if r.Owner, err = postgres.NewRoutedRepository(router); err != nil {
		return nil, err
	}
	if r.Jobs, err = postgres.NewRoutedJobs(router); err != nil {
		return nil, err
	}
	if r.Repairs, err = postgres.NewRoutedRepairs(router); err != nil {
		return nil, err
	}
	if r.Inventory, err = postgres.NewRoutedInventory(router); err != nil {
		return nil, err
	}
	if r.Replication, err = postgres.NewRoutedReplication(router); err != nil {
		return nil, err
	}
	if r.Outbox, err = events.NewRoutedOutbox(router); err != nil {
		return nil, err
	}
	complete = true
	return r, nil
}
