package main

import (
	"context"
	"errors"
	"os"
	"time"

	"memoryplanet/archives/migrations"
	"memoryplanet/platform/shards"
)

func initializeShard(ctx context.Context, args []string) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	if args[0] == "initialize-shards" || args[0] == "migrate-shards" {
		if len(args) != 1 {
			return true, errors.New("shard preparation takes no arguments")
		}
		return true, shards.Prepare(ctx, shards.Preparation{
			Service: "archives", CatalogueFile: os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE"),
			Epoch: os.Getenv("MP_RECOVERY_EPOCH"), InitializePlacement: args[0] == "initialize-shards",
		}, migrations.Apply)
	}
	if args[0] != "initialize-shard" {
		return false, nil
	}
	if len(args) != 2 {
		return true, errors.New("initialize-shard requires a shard ID")
	}
	catalog, _, err := shards.Load(os.Getenv("MP_SHARD_CATALOG_FILE"))
	if err != nil {
		return true, err
	}
	if catalog.Service() != "archives" || catalog.Epoch() != os.Getenv("MP_RECOVERY_EPOCH") {
		return true, errors.New("Archives migration catalogue lineage mismatch")
	}
	deadline, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return true, shards.Initialize(deadline, os.Getenv("MP_DATABASE_URL"), catalog, args[1])
}
