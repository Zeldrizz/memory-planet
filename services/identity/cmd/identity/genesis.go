package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"memoryplanet/identity/internal/bootstrap"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/shards"
)

func initializeGenesis(parent context.Context, logger *slog.Logger) error {
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	catalog, directory, err := shards.Load(os.Getenv("MP_SHARD_CATALOG_FILE"))
	if err != nil {
		return err
	}
	if catalog.Service() != "identity" || catalog.Epoch() != os.Getenv("MP_RECOVERY_EPOCH") || catalog.Version() != 1 {
		return errors.New("identity genesis catalogue lineage mismatch")
	}
	nodes := []bootstrap.Node{}
	for _, endpoint := range catalog.Endpoints() {
		dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return err
		}
		if err := migrations.Apply(ctx, dsn); err != nil {
			return errors.New("identity genesis schema preparation failed")
		}
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			return err
		}
		nodes = append(nodes, bootstrap.Node{ID: endpoint.ID, DSN: dsn})
	}
	result, err := bootstrap.Genesis(ctx, catalog, nodes)
	if err != nil {
		return err
	}
	logger.Info("identity genesis ready", "shards", result.Shards)
	return nil
}
