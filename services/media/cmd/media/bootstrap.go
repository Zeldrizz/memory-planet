package main

import (
	"context"
	"errors"
	"os"
	"strconv"
	"time"

	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/shards"
)

// Migration commands execute before application configuration and never mount
// privileged credentials into the HTTP process. Control activation is explicit.
func shardCommand(ctx context.Context, args []string) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	switch args[0] {
	case "initialize-shards", "migrate-shards":
		if len(args) != 1 {
			return true, errors.New("shard preparation takes no arguments")
		}
		return true, shards.Prepare(ctx, shards.Preparation{
			Service: "media", CatalogueFile: os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE"),
			Epoch: os.Getenv("MP_RECOVERY_EPOCH"), InitializePlacement: args[0] == "initialize-shards",
		}, migrations.Apply)
	case "initialize-shard", "initialize-archive-capacity":
		if len(args) != 2 {
			return true, errors.New("initialize-shard requires a shard ID; initialize-archive-capacity requires total bytes")
		}
	case "initialize-quota-policy", "initialize-quota-coordinator", "initialize-runtime", "initialize-replication":
		if len(args) != 1 {
			return true, errors.New("Media initializer takes no arguments")
		}
	default:
		return false, nil
	}
	path := os.Getenv("MP_SHARD_CATALOG_FILE")
	var limit int64
	if args[0] != "initialize-shard" {
		path = os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE")
	}
	if args[0] == "initialize-archive-capacity" {
		var err error
		limit, err = strconv.ParseInt(args[1], 10, 64)
		if err != nil || limit < 1 {
			return true, errors.New("positive archive capacity in bytes required")
		}
	}
	catalog, directory, err := shards.Load(path)
	if err != nil {
		return true, err
	}
	if catalog.Service() != "media" || catalog.Epoch() != os.Getenv("MP_RECOVERY_EPOCH") {
		return true, errors.New("Media migration catalogue lineage mismatch")
	}
	deadline, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if args[0] == "initialize-replication" {
		target, err := config.LoadReplicationTarget(os.Getenv("MP_REPLICATION_TARGET_FILE"))
		if err != nil {
			return true, err
		}
		return true, postgres.InitializeReplication(deadline, catalog, directory, target)
	}
	if args[0] == "initialize-shard" {
		return true, shards.Initialize(deadline, os.Getenv("MP_DATABASE_URL"), catalog, args[1])
	}
	if catalog.ControlShard() == "" {
		return true, errors.New("explicit Media control primary required")
	}
	dsns := make(map[string]string, len(catalog.Endpoints()))
	for _, endpoint := range catalog.Endpoints() {
		dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return true, err
		}
		dsns[endpoint.ID] = dsn
	}
	if args[0] == "initialize-quota-policy" {
		return true, postgres.InitializeQuotaPolicy(deadline, catalog, dsns)
	}
	if args[0] == "initialize-quota-coordinator" {
		return true, postgres.InitializeQuotaCoordinator(deadline, catalog, dsns)
	}
	if args[0] == "initialize-runtime" {
		return true, postgres.InitializeRuntime(deadline, catalog, dsns)
	}
	return true, postgres.InitializeArchiveCapacity(deadline, catalog, dsns, limit)
}
