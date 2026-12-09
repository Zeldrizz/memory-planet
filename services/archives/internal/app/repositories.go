// Package app composes the Archives API and worker around the same guarded
// owner router. Migration credentials and initialization are separate commands.
package app

import (
	"context"
	"errors"

	"memoryplanet/archives/internal/config"
	"memoryplanet/archives/internal/postgres"
	"memoryplanet/platform/shards"
)

type Repositories struct {
	Router *shards.Router
	Owner  *postgres.RoutedRepository
}

func OpenRepositories(ctx context.Context, cfg config.Config) (*Repositories, error) {
	catalog, directory, err := shards.Load(cfg.ShardCatalogFile)
	if err != nil {
		return nil, err
	}
	if catalog.Service() != "archives" || catalog.Epoch() != cfg.Epoch || cfg.DSN != "" {
		return nil, errors.New("Archives catalogue lineage mismatch")
	}
	// The SDK fences every owner/bucket/technical root before any callback.
	// It requires the exact initialized epoch, primary and active placement;
	// the legacy SQL adapter never gets a chance to bind an empty epoch.
	options := cfg.ShardOptions
	router, err := shards.Open(ctx, catalog, directory, options)
	if err != nil {
		return nil, err
	}
	owner, err := postgres.NewRoutedRepository(router)
	if err != nil {
		router.Close()
		return nil, err
	}
	return &Repositories{Router: router, Owner: owner}, nil
}
