package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/discovery/internal/cacheadmin"
	"memoryplanet/discovery/internal/catalogadmin"
	"memoryplanet/discovery/internal/config"
	"memoryplanet/discovery/internal/geodata"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/internal/worker"
	"memoryplanet/discovery/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/telemetry"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-cache-upgrade" {
		return cacheadmin.RunUpgrade(ctx)
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-cache" {
		return cacheadmin.Run(ctx)
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-broker" {
		deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		return worker.ConfigureBroker(deadline)
	}
	if len(os.Args) == 2 && (os.Args[1] == "initialize-shards" || os.Args[1] == "migrate-shards") {
		return shards.Prepare(ctx, shards.Preparation{
			Service: "discovery", CatalogueFile: os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE"),
			Epoch: os.Getenv("MP_RECOVERY_EPOCH"), InitializePlacement: os.Args[1] == "initialize-shards",
		}, migrations.Apply)
	}
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL"))
	}
	if len(os.Args) == 3 && os.Args[1] == "initialize-shard" {
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		catalog, _, err := shards.Load(os.Getenv("MP_SHARD_CATALOG_FILE"))
		if err != nil {
			return err
		}
		if catalog.Service() != "discovery" || catalog.Epoch() != os.Getenv("MP_RECOVERY_EPOCH") {
			return errors.New("Discovery shard catalogue lineage mismatch")
		}
		return shards.Initialize(deadline, os.Getenv("MP_DATABASE_URL"), catalog, os.Args[2])
	}
	if len(os.Args) == 5 && os.Args[1] == "fetch-catalog" {
		return geodata.Fetch(ctx, os.Args[2], os.Args[3], os.Args[4])
	}
	if len(os.Args) == 4 && os.Args[1] == "import-catalog-shards" {
		result, err := catalogadmin.ImportShards(ctx, catalogadmin.Import{
			CatalogueFile: os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE"),
			Epoch:         os.Getenv("MP_RECOVERY_EPOCH"), Archive: os.Args[2], SHA256: os.Args[3],
		})
		if err == nil {
			logger.Info("city catalogue prepared", "primaries", result.Primaries, "cities", result.Cities)
		}
		return err
	}
	if len(os.Args) == 4 && os.Args[1] == "import-catalog" {
		if err := geodata.VerifyArchive(ctx, os.Args[2], os.Args[3]); err != nil {
			return err
		}
		deadline, cancel := context.WithTimeout(ctx, 10*time.Minute)
		defer cancel()
		count, err := catalogadmin.ImportPrimary(deadline, os.Getenv("MP_DATABASE_URL"), os.Getenv("MP_RECOVERY_EPOCH"), os.Args[2], os.Args[3])
		if err != nil {
			return errors.New("catalog import rejected; previous complete catalog retained")
		}
		logger.Info("city catalog imported", "cities", count)
		return nil
	}

	c, err := config.Load()
	if err != nil {
		return err
	}
	if c.ShardCatalogFile != "" {
		catalog, directory, err := shards.Load(c.ShardCatalogFile)
		if err != nil {
			return err
		}
		if catalog.Service() != "discovery" || catalog.Epoch() != c.Epoch {
			return errors.New("Discovery shard catalogue lineage mismatch")
		}
		router, err := shards.Open(ctx, catalog, directory, c.ShardOptions)
		if err != nil {
			return err
		}
		defer router.Close()
		telemetry.Default().Registry.MustRegister(router)
		repository, err := postgres.NewRoutedRepository(router, c.CatalogSHA)
		if err != nil {
			return err
		}
		if len(os.Args) == 2 && os.Args[1] == "worker" {
			deliveries, err := events.NewRoutedInbox(router)
			if err != nil {
				return err
			}
			return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), repository.Ready,
				func(ctx context.Context) error { return worker.Run(ctx, c, repository, deliveries, logger) })
		}
		return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), repository.Ready,
			func(ctx context.Context) error { return serveAPI(ctx, c, logger, repository, router, nil) })
	}
	pool, err := database.Open(ctx, c.DSN, "discovery", 8)
	if err != nil {
		return err
	}
	defer pool.Close()
	telemetry.Default().ObserveDatabase(pool)
	return runtimehealth.Run(
		ctx,
		os.Getenv("MP_DIAGNOSTICS_ADDR"),
		func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, c.Epoch) },
		func(ctx context.Context) error {
			store := &postgres.Store{Pool: pool, Epoch: c.Epoch}
			if len(os.Args) == 2 && os.Args[1] == "worker" {
				return worker.Run(ctx, c, store, events.LocalInbox{
					Pool:  pool,
					Check: func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, c.Epoch) },
				}, logger)
			}
			return serveAPI(ctx, c, logger, store, nil, func(handler http.Handler) http.Handler {
				return recovery.ProtectEpoch(pool, c.Epoch, handler)
			})
		},
	)
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "discovery")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if len(os.Args) >= 2 && os.Args[1] == "stage-legacy-projection" {
		if err := stageProjection(ctx, os.Args[2:], os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("discovery stopped")
		os.Exit(1)
	}
}
