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

	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/media/internal/cancellation"
	"memoryplanet/media/internal/codec"
	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/deletion"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/provisioning"
	"memoryplanet/media/internal/quota"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/media/internal/transport"
	"memoryplanet/media/internal/upload"
	"memoryplanet/media/internal/usage"
	"memoryplanet/media/internal/worker"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/identityclient"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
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
	if handled, err := shardCommand(ctx, os.Args[1:]); handled {
		return err
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	pool, err := database.Open(ctx, cfg.DSN, "media", 12)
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
			tlsConfig, err := identitytls.Server(cfg.TLS)
			if err != nil {
				return err
			}
			authTLS, err := identitytls.Client(cfg.TLS, "identity")
			if err != nil {
				return err
			}
			authHTTP := servicehttp.Client(authTLS)
			defer authHTTP.CloseIdleConnections()
			authority := &identityclient.Client{
				Audience: "media",
				RPC:      servicehttp.RPC{HTTP: authHTTP, Endpoint: cfg.IdentityURL},
			}
			memoryTLS, err := identitytls.Client(cfg.TLS, "memories")
			if err != nil {
				return err
			}
			memoryHTTP := servicehttp.Client(memoryTLS)
			defer memoryHTTP.CloseIdleConnections()
			memoryClient := upload.HTTPMemories{
				RPC: servicehttp.RPC{HTTP: memoryHTTP, Endpoint: cfg.MemoriesURL},
			}
			archiveTLS, err := identitytls.Client(cfg.TLS, "archives")
			if err != nil {
				return err
			}
			archiveHTTP := servicehttp.Client(archiveTLS)
			defer archiveHTTP.CloseIdleConnections()
			archiveService := archiveio.Service{
				Repository: store,
				Identity:   authority,
				Epoch:      cfg.Epoch,
				Authority: archiveio.HTTPAuthority{
					RPC: servicehttp.RPC{HTTP: archiveHTTP, Endpoint: cfg.ArchivesURL},
				},
				Memories: archiveio.HTTPInclusion{RPC: memoryClient.RPC},
			}
			blobs := s3store.New(cfg.Storage)
			if len(os.Args) == 2 && os.Args[1] == "configure-cors" {
				deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				return blobs.ConfigureCORS(deadline, os.Getenv("MP_PUBLIC_ORIGIN"))
			}

			archiveService.Blobs = blobs
			archiveService.Safety = economy.DeletionGuard{Repository: store, Blobs: blobs}
			if len(os.Args) == 2 && os.Args[1] == "transfer-worker" {
				worker := upload.Worker{
					Archives:   archiveService.Authority,
					Repository: store,
					Blobs:      blobs,
					Identity:   authority,
					Memories:   memoryClient,
				}
				runner := jobs.Runner{
					Repo:        store,
					Role:        "media-transfer",
					Concurrency: 2,
					Logger:      logger,
					Handlers:    worker.Handlers(),
				}
				return runner.Run(ctx)
			}
			if len(os.Args) == 2 && os.Args[1] == "control-worker" {
				return worker.Control(
					ctx,
					cfg,
					pool,
					store,
					blobs,
					authority,
					authority.RPC,
					memoryClient.RPC,
					logger,
				)
			}
			if len(os.Args) == 2 && os.Args[1] == "codec-worker" {
				scratch := os.Getenv("MP_SCRATCH_DIR")
				if scratch == "" {
					return errors.New("media codec scratch directory required")
				}
				decoder := codec.Sandbox{MaxPixels: 100_000_000, MaxDuration: 15 * time.Minute}
				if err := decoder.Check(ctx, scratch); err != nil {
					return err
				}
				processor := processing.Worker{
					Repo:     store,
					Blobs:    blobs,
					Identity: authority,
					Decoder:  decoder,
					Scratch:  scratch,
				}
				runner := jobs.Runner{
					Repo:        store,
					Role:        "media-codec",
					Concurrency: 1,
					Logger:      logger,
					Handlers:    processor.Handlers(),
				}
				return runner.Run(ctx)
			}
			actions := attachment.Service{
				Authority:  attachment.HTTPAuthority{RPC: memoryClient.RPC},
				Repository: store,
				Epoch:      cfg.Epoch,
			}
			server := transport.Server{
				Audit: store,
				ImportFiles: archiveio.FileService{
					Imports:    archiveio.ImportService{Storage: archiveService, Repository: store},
					Memories:   memoryClient,
					Repository: store,
					Blobs:      blobs,
				},
				ImportBudgets: archiveio.BudgetService{
					Imports:    archiveio.ImportService{Storage: archiveService, Repository: store},
					Repository: store,
				},
				ImportCancellation: transport.ArchiveCommands{
					RPC: servicehttp.RPC{HTTP: archiveHTTP, Endpoint: cfg.ArchivesURL},
				},
				ImportSources:  archiveio.ImportService{Storage: archiveService, Repository: store},
				ImportRoutes:   store,
				ArchiveOutputs: archiveService,
				Archives:       archiveService,
				StorageUsage: usage.Service{
					Repository: store,
					Identity:   authority,
					Memories:   usage.HTTPLifecycle{RPC: memoryClient.RPC},
					Epoch:      cfg.Epoch,
				},
				EconomyCommands: economy.Service{
					Authority:  memoryClient.RPC,
					Identity:   authority,
					Repository: store,
					Epoch:      cfg.Epoch,
				},
				EconomyQueries: store,
				Deleter: deletion.Service{
					Identity:   authority,
					Authority:  authority.RPC,
					Repository: store,
					Epoch:      cfg.Epoch,
				},
				Inspector:     store,
				Cancellations: store,
				CancelCoordinator: cancellation.Service{
					Repository: store,
					Memories:   memoryClient.RPC,
					Actions:    actions,
				},
				QuotaQueries: store,
				QuotaCommands: quota.Service{
					Authority:  authority.RPC,
					Repository: quota.Immediate{Identity: authority, Repository: store},
				},
				Contents:       store,
				ContentAccess:  transport.MemoryAccess{RPC: memoryClient.RPC},
				Streams:        make(chan struct{}, 16),
				Authority:      authority,
				TransferAccess: transport.MemoryAccess{RPC: memoryClient.RPC},
				Transfers:      store,
				Blobs:          blobs,
				Actions: attachment.Service{
					Authority:  attachment.HTTPAuthority{RPC: memoryClient.RPC},
					Repository: store,
					Epoch:      cfg.Epoch,
				},
				Uploads: upload.Service{Archives: archiveService.Authority,
					Identity:     authority,
					Memories:     memoryClient,
					Repository:   store,
					Epoch:        cfg.Epoch,
					MaxFileBytes: cfg.MaxFileBytes,
				},
				Provisioner: provisioning.Service{
					Identity:   authority,
					Repository: store,
					Epoch:      cfg.Epoch,
				},
				Ready:  pool.Ping,
				Logger: logger,
			}
			listener, err := net.Listen("tcp", cfg.Listen)
			if err != nil {
				return errors.New("media listener unavailable")
			}
			defer listener.Close()
			logger.Info("media service started", "transport", "mtls")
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
	logger := diagnostics.NewLogger(os.Stdout, "media")
	slog.SetDefault(logger)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, logger); err != nil {
		logger.With(diagnostics.Cause(err)).Error("media stopped")
		os.Exit(1)
	}
}
