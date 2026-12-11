package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/memories/internal/app"
	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/worker"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/telemetry"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) >= 2 {
		switch os.Args[1] {
		case "stage-legacy-library", "verify-legacy-library":
			return legacyLibrary(ctx, os.Args[1], os.Args[2:], os.Stdout)
		}
	}
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL"))
	}
	if handled, err := initializeShard(ctx, os.Args[1:]); handled {
		return err
	}
	role := "api"
	if len(os.Args) > 1 {
		role = os.Args[1]
	}
	if len(os.Args) > 2 || role != "api" && role != "worker" {
		return errors.New("unknown Memories command")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	catalog, directory, err := shards.Load(cfg.ShardCatalogFile)
	if err != nil {
		return err
	}
	if catalog.Service() != "memories" || catalog.Epoch() != cfg.Epoch {
		return errors.New("Memories shard catalogue lineage mismatch")
	}
	router, err := shards.Open(ctx, catalog, directory, cfg.ShardOptions)
	if err != nil {
		return err
	}
	defer router.Close()
	telemetry.Default().Registry.MustRegister(router)
	clients, err := app.OpenClients(cfg)
	if err != nil {
		return err
	}
	defer clients.Close()
	repositories, err := app.NewRepositories(router, clients.Identity, cfg.Keys.Journal)
	if err != nil {
		return err
	}
	return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), router.CheckOpen, func(ctx context.Context) error {
		if role == "worker" {
			return worker.Run(ctx, cfg, repositories, clients, logger)
		}
		tlsConfig, err := identitytls.Server(cfg.TLS)
		if err != nil {
			return err
		}
		server := repositories.Server(cfg, clients, logger)
		listener, err := net.Listen("tcp", cfg.Listen)
		if err != nil {
			return errors.New("Memories listener unavailable")
		}
		defer listener.Close()
		logger.Info("memories service started", "transport", "mtls")
		return servicehttp.Serve(ctx, listener, server.Handler(), tlsConfig)
	})
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "memories")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("memories stopped")
		os.Exit(1)
	}
}
