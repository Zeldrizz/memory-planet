// Package catalogadmin prepares the public city catalogue through explicit
// operator commands. API and projector processes never receive this capability.
package catalogadmin

import (
	"context"
	"errors"
	"fmt"
	"time"

	"memoryplanet/discovery/internal/geodata"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/platform/database"
	"memoryplanet/platform/shards"
)

type Import struct {
	CatalogueFile string
	Epoch         string
	Archive       string
	SHA256        string
}

type Result struct {
	Primaries int
	Cities    int64
}

// ImportShards validates every connection file before writing to any primary.
// A completed primary is safe to revisit: its matching complete version is kept.
// If a later node fails, rerunning resumes without discarding earlier versions.
func ImportShards(ctx context.Context, in Import) (Result, error) {
	var result Result
	if err := geodata.VerifyArchive(ctx, in.Archive, in.SHA256); err != nil {
		return result, err
	}
	catalog, directory, err := shards.Load(in.CatalogueFile)
	if err != nil {
		return result, err
	}
	if catalog.Service() != "discovery" || catalog.Epoch() != in.Epoch {
		return result, errors.New("city catalogue service or recovery epoch mismatch")
	}
	endpoints := catalog.Endpoints()
	dsns := make([]string, len(endpoints))
	for i, endpoint := range endpoints {
		if endpoint.ConnectionMode == shards.TransactionPool {
			return result, errors.New("city import requires direct primary connections")
		}
		dsn, err := shards.EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return result, err
		}
		if _, err := database.DedicatedConfig(dsn, "discovery", "migration"); err != nil {
			return result, err
		}
		dsns[i] = dsn
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	for i, endpoint := range endpoints {
		step, stop := context.WithTimeout(ctx, 10*time.Minute)
		count, err := ImportPrimary(step, dsns[i], in.Epoch, in.Archive, in.SHA256)
		stop()
		if err != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			// Driver errors can contain credentials. Expose only the shard ID.
			return result, fmt.Errorf("city import failed on shard %s; rerun the same version", endpoint.ID)
		}
		result.Primaries++
		result.Cities = count
	}
	return result, ctx.Err()
}

// ImportPrimary uses the same verified TLS1.3/SCRAM/PLUS connection as migrations.
// Only the dedicated Discovery migration login can assume its database owner.
func ImportPrimary(ctx context.Context, dsn, epoch, archive, sha string) (int64, error) {
	conn, err := database.OpenMigration(ctx, dsn, "discovery")
	if err != nil {
		return 0, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	}()
	if _, err := conn.Exec(ctx, "SET ROLE mp_discovery_owner"); err != nil {
		return 0, errors.New("city import requires Discovery migration credentials")
	}
	store := postgres.Store{Pool: conn, Epoch: epoch}
	return store.ImportCities(ctx, archive, sha, 100000)
}
