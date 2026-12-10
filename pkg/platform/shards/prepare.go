package shards

import (
	"context"
	"errors"
	"fmt"
	"time"

	"memoryplanet/platform/database"
)

// Preparation is an explicit deployment capability. API and worker startup
// never receive the migration catalogue or invoke this operation.
type Preparation struct {
	Service             string
	CatalogueFile       string
	Epoch               string
	InitializePlacement bool
}

// Prepare validates all connection files before the first schema change. Each
// primary commits its own versioned migrations; a later failure is resumable.
// Initial placement is opt-in and can never move an existing owner bucket.
func Prepare(ctx context.Context, in Preparation, migrate func(context.Context, string) error) error {
	if migrate == nil {
		return errors.New("service migration function required")
	}
	catalog, directory, err := Load(in.CatalogueFile)
	if err != nil {
		return err
	}
	if catalog.Service() != in.Service || catalog.Epoch() != in.Epoch {
		return errors.New("migration catalogue service or recovery epoch mismatch")
	}
	if in.InitializePlacement {
		if catalog.Version() != 1 {
			return errors.New("initial placement requires the original catalogue")
		}
		for _, route := range catalog.routes {
			if route.Generation != 1 {
				return errors.New("initial placement cannot change moved buckets")
			}
		}
	}
	dsns := make(map[string]string, len(catalog.endpoints))
	for _, endpoint := range catalog.endpoints {
		if endpoint.ConnectionMode == TransactionPool {
			return errors.New("migration catalogue must use direct primary connections")
		}
		dsn, err := EndpointDSN(catalog, directory, endpoint.ID)
		if err != nil {
			return err
		}
		if _, err := database.DedicatedConfig(dsn, in.Service, "migration"); err != nil {
			return err
		}
		dsns[endpoint.ID] = dsn
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	for _, endpoint := range catalog.endpoints {
		if err := ctx.Err(); err != nil {
			return err
		}
		step, stop := context.WithTimeout(ctx, time.Minute)
		err := migrate(step, dsns[endpoint.ID])
		stop()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// A driver/callback error can contain a password-bearing DSN.
			return fmt.Errorf("schema preparation failed on shard %s", endpoint.ID)
		}
		if in.InitializePlacement {
			step, stop = context.WithTimeout(ctx, time.Minute)
			err = Initialize(step, dsns[endpoint.ID], catalog, endpoint.ID)
			stop()
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return fmt.Errorf("placement initialization failed on shard %s", endpoint.ID)
			}
		}
	}
	return ctx.Err()
}
