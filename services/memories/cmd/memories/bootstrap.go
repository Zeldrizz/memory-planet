package main

import (
	"context"
	"errors"
	"os"
	"time"

	"memoryplanet/platform/shards"
)

func initializeShard(ctx context.Context, args []string) (bool, error) {
	if len(args) == 0 || args[0] != "initialize-shard" {
		return false, nil
	}
	if len(args) != 2 {
		return true, errors.New("initialize-shard requires a shard ID")
	}
	catalog, _, err := shards.Load(os.Getenv("MP_SHARD_CATALOG_FILE"))
	if err != nil {
		return true, err
	}
	if catalog.Service() != "memories" || catalog.Epoch() != os.Getenv("MP_RECOVERY_EPOCH") {
		return true, errors.New("Memories migration catalogue lineage mismatch")
	}
	deadline, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return true, shards.Initialize(deadline, os.Getenv("MP_DATABASE_URL"), catalog, args[1])
}
