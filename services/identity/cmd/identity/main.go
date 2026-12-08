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
	"memoryplanet/platform/telemetry"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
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
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	tlsConfig, err := identitytls.Server(cfg.TLS)
	if err != nil {
		return err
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
			var repository apiRepository = store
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
			logger.Info("identity service started", "transport", "mtls")
			return servicehttp.Serve(
				ctx,
				listener,
				recovery.ProtectEpoch(pool, cfg.Epoch, server.Handler()),
				tlsConfig,
			)
		},
	)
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
