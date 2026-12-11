package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/media/internal/app"
	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/media/internal/worker"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/runtimehealth"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/telemetry"
)

func run(ctx context.Context, logger *slog.Logger) error {
	if len(os.Args) >= 2 && os.Args[1] == "stage-legacy-storage" {
		return stageStorage(ctx, os.Args[2:], os.Stdout)
	}
	if len(os.Args) == 3 && os.Args[1] == "probe" {
		return runtimehealth.Probe(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), os.Args[2])
	}
	if len(os.Args) == 2 && os.Args[1] == "migrate" {
		deadline, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL"))
	}
	if len(os.Args) == 2 && os.Args[1] == "configure-cors" {
		storage, err := config.LoadObjectStorage()
		if err != nil {
			return err
		}
		deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return s3store.New(storage).ConfigureCORS(deadline, os.Getenv("MP_PUBLIC_ORIGIN"))
	}
	if len(os.Args) > 1 && os.Args[1] == "replication-inventory" {
		return replicationInventory(ctx, os.Args[2:], os.Stdout)
	}
	if handled, err := shardCommand(ctx, os.Args[1:]); handled {
		return err
	}
	role := "api"
	if len(os.Args) > 1 {
		role = os.Args[1]
	}
	if len(os.Args) > 2 || (role != "api" && role != "transfer-worker" && role != "codec-worker" && role != "control-worker") {
		return errors.New("unknown Media command")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	blobs := s3store.New(cfg.Storage)
	repositories, err := app.OpenRepositories(ctx, cfg)
	if err != nil {
		return err
	}
	defer repositories.Router.Close()
	telemetry.Default().Registry.MustRegister(repositories.Router)
	clients, err := app.OpenClients(cfg)
	if err != nil {
		return err
	}
	defer clients.Close()
	return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), repositories.Router.CheckOpen, func(ctx context.Context) error {
		switch role {
		case "transfer-worker":
			return repositories.Transfer(ctx, clients, blobs, logger)
		case "codec-worker":
			return repositories.Codec(ctx, clients, blobs, os.Getenv("MP_SCRATCH_DIR"), logger)
		case "control-worker":
			return worker.Control(ctx, cfg, repositories, clients, blobs, logger)
		default:
			return serve(ctx, cfg, repositories, clients, blobs, logger)
		}
	})
}

func serve(ctx context.Context, cfg config.Config, repositories *app.Repositories, clients *app.Clients, blobs app.Blobs, logger *slog.Logger) error {
	tlsConfig, err := identitytls.Server(cfg.TLS)
	if err != nil {
		return err
	}
	server := repositories.Server(cfg, clients, blobs, logger)
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return errors.New("Media listener unavailable")
	}
	defer listener.Close()
	logger.Info("media service started", "transport", "mtls")
	return servicehttp.Serve(ctx, listener, server.Handler(), tlsConfig)
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "media")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if len(os.Args) >= 2 && os.Args[1] == "verify-legacy-storage" {
		if err := verifyStorage(ctx, os.Args[2:], os.Stdout); err != nil {
			// This operator command renders its own diagnostics. Database and
			// storage errors are reduced to safe messages at the call sites.
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("media stopped")
		os.Exit(1)
	}
}
