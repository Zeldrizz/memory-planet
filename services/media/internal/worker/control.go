package worker

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"memoryplanet/media/internal/attachment"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/cancellation"
	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/deletion"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/servicehttp"
)

func Control(
	ctx context.Context,
	cfg config.Config,
	pool *pgxpool.Pool,
	store *postgres.Store,
	blobs blob.Store,
	authority processing.OwnerAuthority,
	identity, memories servicehttp.RPC,
	logger *slog.Logger,
) error {
	journalTLS, err := identitytls.Client(cfg.TLS, "privacy-journal")
	if err != nil {
		return err
	}
	journalHTTP := servicehttp.Client(journalTLS)
	defer journalHTTP.CloseIdleConnections()
	journal := privacysink.Client{HTTP: journalHTTP, Endpoint: cfg.JournalURL}
	safety := economy.DeletionGuard{Repository: store, Blobs: blobs}
	cleaner := storage.Cleaner{Repository: store, Blobs: blobs, Memories: memories, Safety: safety}
	results := processing.ResultDelivery{Repository: store, Identity: authority, Memories: memories}
	handlers := cleaner.Handlers()
	economizer := economy.Worker{Repository: store, Blobs: blobs, Memories: memories, Keys: cfg.Keys.Journal}
	handlers["MEDIA_ECONOMY"] = economizer.Run
	handlers["PRIVACY_JOURNAL"] = func(ctx context.Context, job jobs.Job) error {
		raw, err := store.JournalEnvelope(ctx, job)
		if err != nil {
			return err
		}
		receipt, err := journal.Append(ctx, raw)
		if err != nil {
			return err
		}
		return store.AcknowledgePrivacy(ctx, job, receipt)
	}

	accountCleaner := deletion.Cleaner{Repository: store, Blobs: blobs, Safety: safety}
	handlers["ACCOUNT_CLEANUP"] = accountCleaner.Run
	cancellations := cancellation.Service{Repository: store, Memories: memories, Actions: attachment.Service{
		Authority: attachment.HTTPAuthority{RPC: memories}, Repository: store, Epoch: cfg.Epoch}}
	handlers["UPLOAD_CANCEL"] = func(ctx context.Context, job jobs.Job) error {
		return cancellations.Once(ctx, job.AggregateID, job.OwnerID)
	}
	handlers["ASSET_RESULT"] = results.Send
	handlers["QUOTA_RECEIPT"] = func(ctx context.Context, job jobs.Job) error {
		reference, receipt, err := store.QuotaDelivery(ctx, job.AggregateID)
		if err != nil {
			return err
		}
		return identity.Call(
			ctx,
			"PUT",
			"/internal/v1/admin/commands/"+receipt.CommandID+"/receipt?actor="+reference.ActorID,
			"",
			receipt,
			nil,
		)
	}

	runner := jobs.Runner{
		Repo:        store,
		Role:        "media-control",
		Concurrency: 2,
		Logger:      logger,
		Handlers:    handlers,
	}
	tlsConfig, err := identitytls.Client(cfg.TLS, "nats")
	if err != nil {
		return err
	}
	connection, stream, err := events.Connect(
		os.Getenv("MP_NATS_URL"),
		nats.Secure(tlsConfig),
		nats.CustomInboxPrefix("_INBOX.media"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.With(diagnostics.Cause(err)).Error("media broker operation rejected")
		}),
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	relay := events.Relay{
		Ready:     func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, cfg.Epoch) },
		Pool:      pool,
		Producer:  "media",
		Epoch:     cfg.Epoch,
		Publisher: events.JetStreamPublisher{Stream: stream},
	}
	var group sync.WaitGroup
	group.Go(func() { _ = runner.Run(ctx) })
	group.Go(func() {
		for ctx.Err() == nil {
			work, err := relay.Once(ctx)
			if err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("media outbox retry")
			}
			if work && err == nil {
				continue
			}
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	})
	reconciliation := storage.Reconciler{Repository: store, Blobs: blobs, Safety: safety}
	group.Go(func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			maintenance, cancelMaintenance := context.WithTimeout(ctx, 15*time.Second)
			if err := store.ReconcileUploads(maintenance); err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("media upload reconciliation retry")
			}
			if err := store.ReconcileFailedMedia(maintenance); err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("media failed processing reconciliation retry")
			}
			cancelMaintenance()
			for _, kind := range []string{"RETIRED", "OBJECTS", "MULTIPARTS"} {
				if err := reconciliation.Once(ctx, kind); err != nil && ctx.Err() == nil {
					logger.With(diagnostics.Cause(err)).Warn("media inventory retry", "kind", kind)
				}
			}
		}
	})
	group.Wait()
	return nil
}
