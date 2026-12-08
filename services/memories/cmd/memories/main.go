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

	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/deletion"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/exports"
	"memoryplanet/memories/internal/imports"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/observability"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/provisioning"
	"memoryplanet/memories/internal/transport"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/memories/internal/worker"
	"memoryplanet/memories/migrations"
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
	pool, err := database.Open(ctx, cfg.DSN, "memories", 12)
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
			tlsConfig, err := identitytls.Server(cfg.TLS)
			if err != nil {
				return err
			}
			authTLS, err := identitytls.Client(cfg.TLS, "identity")
			if err != nil {
				return err
			}
			client := servicehttp.Client(authTLS)
			defer client.CloseIdleConnections()
			authority := &identityclient.Client{
				Audience: "memories",
				RPC:      servicehttp.RPC{HTTP: client, Endpoint: cfg.IdentityURL},
			}
			mediaTLS, err := identitytls.Client(cfg.TLS, "media")
			if err != nil {
				return err
			}
			mediaClient := servicehttp.Client(mediaTLS)
			defer mediaClient.CloseIdleConnections()
			media := uploads.HTTPMedia{RPC: servicehttp.RPC{HTTP: mediaClient, Endpoint: cfg.MediaURL}}
			discoveryTLS, err := identitytls.Client(cfg.TLS, "discovery")
			if err != nil {
				return err
			}
			discoveryClient := servicehttp.Client(discoveryTLS)
			defer discoveryClient.CloseIdleConnections()
			mapService := mapread.Service{
				Access: access.Service{Directory: authority, Relations: store},
				Index: mapread.HTTPIndex{
					RPC: servicehttp.RPC{HTTP: discoveryClient, Endpoint: cfg.DiscoveryURL},
				},
				Keys: cfg.Keys.Cursor,
				Within: func(ctx context.Context, snapshot access.Snapshot, _ []string, fn func(mapread.Repository) error) error {
					return store.WithRequest(
						ctx,
						snapshot,
						func(scoped *postgres.Store) error { return fn(scoped) },
					)
				},
			}
			archivesTLS, err := identitytls.Client(cfg.TLS, "archives")
			if err != nil {
				return err
			}
			archivesClient := servicehttp.Client(archivesTLS)
			defer archivesClient.CloseIdleConnections()
			exportService := exports.Service{
				Repository: store,
				Identity:   authority,
				Authority: exports.HTTPAuthority{
					RPC: servicehttp.RPC{HTTP: archivesClient, Endpoint: cfg.ArchivesURL},
				},
				Epoch: cfg.Epoch,
			}
			importService := imports.Service{
				Files:      store,
				Repository: store,
				Identity:   authority,
				Authority:  exportService.Authority,
				Epoch:      cfg.Epoch,
			}
			server := transport.Server{
				Creations:          observability.NewCreations(telemetry.Default().Registry),
				Audit:              store,
				Imports:            importService,
				Exports:            exportService,
				Map:                mapService,
				Projection:         store,
				StorageLifecycle:   store,
				EconomyRecords:     store,
				EconomyCoordinator: economy.Coordinator{Repository: store, Media: media.RPC},
				Delegations:        authority,
				CancelledUploads:   store,
				MediaRPC:           media.RPC,
				MaxFileBytes:       cfg.MaxFileBytes,
				UploadProofs:       store,
				UploadReader:       media,
				UploadCoordinator:  uploads.Coordinator{Repository: store, Media: media},
				Actions:            store,
				Deleter: deletion.Service{
					Identity:   authority,
					Repository: store,
					Epoch:      cfg.Epoch,
					Keys:       cfg.Keys.Journal,
				},
				Physical:    store,
				Owners:      authority,
				Authority:   authority,
				Access:      access.Service{Directory: authority, Relations: store},
				Provisioner: provisioning.Service{Identity: authority, Repository: store, Epoch: cfg.Epoch},
				Limiter:     store,
				Ready:       pool.Ping,
				Logger:      logger,
				Keys:        transport.Keys{Cursor: cfg.Keys.Cursor, Journal: cfg.Keys.Journal},
				Within: func(ctx context.Context, scope transport.RequestScope, fn func(transport.Repository) error) error {
					return store.WithRequest(
						ctx,
						scope.Snapshot,
						func(scoped *postgres.Store) error { return fn(scoped) },
					)
				},
			}
			listener, err := net.Listen("tcp", cfg.Listen)
			if err != nil {
				return errors.New("memories listener unavailable")
			}
			defer listener.Close()
			logger.Info("memories service started", "transport", "mtls")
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
	logger := diagnostics.NewLogger(os.Stdout, "memories")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("memories stopped")
		os.Exit(1)
	}
}
