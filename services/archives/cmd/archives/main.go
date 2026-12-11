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

	"memoryplanet/archives/internal/app"
	"memoryplanet/archives/internal/config"
	"memoryplanet/archives/internal/inspection"
	"memoryplanet/archives/internal/worker"
	"memoryplanet/archives/migrations"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identitytls"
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
		return migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL"))
	}
	if len(os.Args) > 1 && os.Args[1] == "stage-legacy" {
		return stageLegacy(ctx, os.Args[2:], os.Stdout)
	}
	if handled, err := initializeShard(ctx, os.Args[1:]); handled {
		return err
	}
	role := "api"
	if len(os.Args) > 1 {
		role = os.Args[1]
	}
	if len(os.Args) > 2 || role != "api" && role != "worker" {
		return errors.New("unknown Archives command")
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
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
	services := repositories.Services(cfg, clients)
	return runtimehealth.Run(ctx, os.Getenv("MP_DIAGNOSTICS_ADDR"), repositories.Router.CheckOpen, func(ctx context.Context) error {
		if role == "worker" {
			if err := (inspection.Inspector{Binary: cfg.Inspector}).Check(ctx, cfg.Scratch); err != nil {
				return err
			}
			return worker.Run(ctx, services.Coordinator, logger)
		}
		return serve(ctx, cfg, repositories, clients, services, logger)
	})
}

func serve(ctx context.Context, cfg config.Config, repositories *app.Repositories, clients *app.Clients, services app.Services, logger *slog.Logger) error {
	tls, err := identitytls.Server(cfg.TLS)
	if err != nil {
		return err
	}
	server := repositories.Server(cfg, clients, services, logger)
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return errors.New("archives listener unavailable")
	}
	defer listener.Close()
	logger.Info("archives service started", "transport", "mtls")
	return servicehttp.Serve(ctx, listener, server.Handler(), tls)
}

func main() {
	logger := diagnostics.NewLogger(os.Stdout, "archives")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil && ctx.Err() == nil {
		logger.With(diagnostics.Cause(err)).Error("archives stopped")
		os.Exit(1)
	}
}
