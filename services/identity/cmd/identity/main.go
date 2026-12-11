package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/identity/internal/config"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/signing"
	"memoryplanet/identity/internal/transport"
	"memoryplanet/identity/internal/worker"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/telemetry"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) >= 2 {
		switch os.Args[1] {
		case "verify-placement":
			return verifyPlacement(ctx, os.Args[2:], os.Stdout)
		case "stage-legacy":
			return stageLegacy(ctx, os.Args[2:], os.Stdout)
		}
	}
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	if len(os.Args) == 2 && os.Args[1] == "bootstrap-genesis" {
		return initializeGenesis(ctx, logger)
	}
	if len(os.Args) >= 2 && os.Args[1] == "migrate-shards" {
		initialize := len(os.Args) == 3 && os.Args[2] == "--initialize-placement"
		if len(os.Args) != 2 && !initialize {
			return errors.New("unknown Identity migration option")
		}
		return shards.Prepare(ctx, shards.Preparation{
			Service: "identity", CatalogueFile: os.Getenv("MP_MIGRATION_SHARD_CATALOG_FILE"),
			Epoch: os.Getenv("MP_RECOVERY_EPOCH"), InitializePlacement: initialize,
		}, migrations.Apply)
	}
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		if err := migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL")); err != nil {
			return errors.New("identity migration failed")
		}
		logger.Info("identity migrations applied")
		return nil
	}
	if len(os.Args) != 1 && !(len(os.Args) == 2 && os.Args[1] == "worker") {
		return errors.New("unknown identity command")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.ShardCatalogFile != "" {
		catalog, directory, err := shards.Load(cfg.ShardCatalogFile)
		if err != nil {
			return err
		}
		if catalog.Service() != "identity" || catalog.Epoch() != cfg.Epoch {
			return errors.New("identity shard catalogue lineage mismatch")
		}
		router, err := shards.Open(ctx, catalog, directory, cfg.ShardOptions)
		if err != nil {
			return err
		}
		defer router.Close()
		telemetry.Default().Registry.MustRegister(router)
		repository, err := postgres.NewRoutedRepository(router, cfg.Keys.Mail)
		if err != nil {
			return err
		}
		return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), router.CheckOpen, func(ctx context.Context) error {
			if len(os.Args) == 2 && os.Args[1] == "worker" {
				return worker.RunRouted(ctx, cfg, repository, logger)
			}
			return serveAPI(ctx, cfg, logger, repository, nil)
		})
	}
	pool, err := database.Open(ctx, cfg.DSN, "identity", 12)
	if err != nil {
		return err
	}
	defer pool.Close()
	telemetry.Default().ObserveDatabase(pool)
	return runtimehealth.Run(
		ctx,
		os.Getenv("MP_DIAGNOSTICS_ADDR"),
		func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, cfg.Epoch) },
		func(ctx context.Context) error {
			store := &postgres.Store{Pool: pool, Epoch: cfg.Epoch}
			if len(os.Args) == 2 && os.Args[1] == "worker" {
				return worker.Run(ctx, cfg, pool, store, logger)
			}
			return serveAPI(ctx, cfg, logger, store, func(handler http.Handler) http.Handler {
				return recovery.ProtectEpoch(pool, cfg.Epoch, handler)
			})
		},
	)
}

func serveAPI(ctx context.Context, cfg config.Config, logger *slog.Logger, repository apiRepository, protect func(http.Handler) http.Handler) error {
	tlsConfig, err := identitytls.Server(cfg.TLS)
	if err != nil {
		return err
	}
	auth, err := identity.NewService(repository, cfg.Keys.CSRF, cfg.Keys.Mail, cfg.Origin)
	if err != nil {
		return errors.New("identity authentication initialization failed")
	}
	signer, err := signing.Load(cfg.SigningKey, cfg.SigningKeyID)
	if err != nil {
		return err
	}
	server := transport.Server{
		Profiles:       repository,
		AdminQueries:   repository,
		Operator:       repository,
		Directory:      repository,
		Deletions:      repository,
		JournalKeys:    cfg.Keys.Journal,
		CursorKeys:     cfg.Keys.CSRF,
		Auth:           auth,
		Accounts:       repository,
		Administration: repository,
		Signer:         signer,
		Logger:         logger,
	}
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return errors.New("identity listener unavailable")
	}
	defer listener.Close()
	var handler http.Handler = server.Handler()
	if protect != nil {
		handler = protect(handler)
	}
	logger.Info("identity service started", "transport", "mtls")
	return servicehttp.Serve(ctx, listener, handler, tlsConfig)
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "identity")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("identity stopped")
		os.Exit(1)
	}
}
