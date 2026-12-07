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

	"memoryplanet/archives/internal/config"
	"memoryplanet/archives/internal/deletion"
	"memoryplanet/archives/internal/exporter"
	"memoryplanet/archives/internal/importer"
	"memoryplanet/archives/internal/inspection"
	"memoryplanet/archives/internal/postgres"
	"memoryplanet/archives/internal/transport"
	"memoryplanet/archives/internal/worker"
	"memoryplanet/archives/internal/workflow"
	"memoryplanet/archives/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identityclient"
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
		return migrations.Apply(deadline, os.Getenv("MP_DATABASE_URL"))
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	pool, err := database.Open(ctx, cfg.DSN, "archives", 8)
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
			clients := make(map[string]servicehttp.RPC, 3)
			endpoints := map[string]string{
				"identity": cfg.IdentityURL,
				"memories": cfg.MemoriesURL,
				"media":    cfg.MediaURL,
			}
			for name, url := range endpoints {
				tls, err := identitytls.Client(cfg.TLS, name)
				if err != nil {
					return err
				}
				client := servicehttp.Client(tls)
				defer client.CloseIdleConnections()
				clients[name] = servicehttp.RPC{
					HTTP:        client,
					Endpoint:    url,
					Budget:      8 * time.Second,
					MaxResponse: 20 << 20,
				}
			}
			authority := &identityclient.Client{RPC: clients["identity"], Audience: "archives"}
			coordinator := workflow.Coordinator{
				Repository: store,
				Identity:   authority,
				Memories:   clients["memories"],
				Media:      clients["media"],
			}
			streamTLS, err := identitytls.Client(cfg.TLS, "media")
			if err != nil {
				return err
			}
			stream := servicehttp.ClientWithHeaderTimeout(streamTLS, 30*time.Minute)
			defer stream.CloseIdleConnections()
			coordinator.Exporter = exporter.Exporter{
				Repository: store,
				Identity:   authority,
				Memories:   clients["memories"],
				Media:      clients["media"],
				Stream:     stream,
				Scratch:    cfg.Scratch,
			}
			importService := importer.Service{
				Renewals:      store,
				Application:   store,
				Repository:    store,
				Cancellations: store,
				Memories:      clients["memories"],
				Identity:      authority,
				Media:         clients["media"],
				Stream:        stream,
				Inspector:     inspection.Inspector{Binary: cfg.Inspector},
				Scratch:       cfg.Scratch,
			}
			coordinator.Importer = importService
			if len(os.Args) == 2 && os.Args[1] == "worker" {
				if err = (inspection.Inspector{Binary: cfg.Inspector}).Check(ctx, cfg.Scratch); err != nil {
					return err
				}
				return worker.Run(ctx, coordinator, logger)
			}
			tls, err := identitytls.Server(cfg.TLS)
			if err != nil {
				return err
			}
			server := transport.Server{
				Audit:         store,
				Imports:       importService,
				ImportQueries: store,
				Step:          coordinator.Step,
				Queries:       store,
				Stream:        stream,
				Streams:       make(chan struct{}, 8),
				MediaURL:      cfg.MediaURL,
				Deleter: deletion.Service{
					Identity:   authority,
					Authority:  clients["identity"],
					Repository: store,
					Epoch:      cfg.Epoch,
				},
				Proofs:    store,
				Exports:   coordinator,
				Authority: authority,
				Ready:     pool.Ping,
				Logger:    logger,
			}
			listener, err := net.Listen("tcp", cfg.Listen)
			if err != nil {
				return errors.New("archives listener unavailable")
			}
			defer listener.Close()
			logger.Info("archives service started", "transport", "mtls")
			return servicehttp.Serve(
				ctx,
				listener,
				recovery.ProtectEpoch(pool, cfg.Epoch, server.Handler()),
				tls,
			)
		},
	)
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
