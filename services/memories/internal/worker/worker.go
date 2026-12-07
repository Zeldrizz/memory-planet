package worker

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/servicehttp"
)

func Run(
	ctx context.Context,
	cfg config.Config,
	pool *pgxpool.Pool,
	store *postgres.Store,
	logger *slog.Logger,
) error {
	journalTLS, err := identitytls.Client(cfg.TLS, "privacy-journal")
	if err != nil {
		return err
	}
	client := servicehttp.Client(journalTLS)
	defer client.CloseIdleConnections()
	journal := privacysink.Client{HTTP: client, Endpoint: cfg.JournalURL}
	privacy := jobs.Runner{Repo: store, Role: "memories-privacy", Concurrency: 1, Logger: logger,
		Handlers: map[string]jobs.Handler{"PRIVACY_JOURNAL": func(ctx context.Context, job jobs.Job) error {
			raw, err := store.JournalEnvelope(ctx, job)
			if err != nil {
				return err
			}
			receipt, err := journal.Append(ctx, raw)
			if err != nil {
				return err
			}
			return store.AcknowledgePrivacy(ctx, job, receipt)
		}}}
	mediaTLS, err := identitytls.Client(cfg.TLS, "media")
	if err != nil {
		return err
	}
	mediaClient := servicehttp.Client(mediaTLS)
	defer mediaClient.CloseIdleConnections()
	economyCoordinator := economy.Coordinator{
		Repository: store,
		Media:      servicehttp.RPC{HTTP: mediaClient, Endpoint: cfg.MediaURL},
	}
	actions := jobs.Runner{
		Repo:        store,
		Role:        "memories-attachments",
		Concurrency: 1,
		Logger:      logger,
		Handlers: map[string]jobs.Handler{
			"ECONOMY_COMMAND": func(ctx context.Context, job jobs.Job) error { return economyCoordinator.Once(ctx, job.AggregateID) },
			"ATTACHMENT_ACTION": attachmentActionHandler(
				store,
				servicehttp.RPC{HTTP: mediaClient, Endpoint: cfg.MediaURL},
			),
		},
	}
	coordinator := uploads.Coordinator{
		Repository: store,
		Media:      uploads.HTTPMedia{RPC: servicehttp.RPC{HTTP: mediaClient, Endpoint: cfg.MediaURL}},
	}
	uploadRunner := jobs.Runner{
		Repo:        store,
		Role:        "memories-uploads",
		Concurrency: 1,
		Logger:      logger,
		Handlers: map[string]jobs.Handler{
			"UPLOAD_SAGA": func(ctx context.Context, job jobs.Job) error { return coordinator.Once(ctx, job.AggregateID) },
		},
	}
	brokerTLS, err := identitytls.Client(cfg.TLS, "nats")
	if err != nil {
		return err
	}
	connection, stream, err := events.Connect(
		os.Getenv("MP_NATS_URL"),
		nats.Secure(brokerTLS),
		nats.CustomInboxPrefix(
			"_INBOX.memories",
		),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.With(diagnostics.Cause(err)).Error("memories broker operation rejected")
		}),
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	relay := events.Relay{
		Ready:     func(ctx context.Context) error { return recovery.ReadyEpoch(ctx, pool, store.Epoch) },
		Pool:      pool,
		Producer:  "memories",
		Epoch:     store.Epoch,
		Publisher: events.JetStreamPublisher{Stream: stream},
	}
	var group sync.WaitGroup
	group.Go(func() { _ = privacy.Run(ctx) })
	group.Go(func() { _ = actions.Run(ctx) })
	group.Go(func() { _ = uploadRunner.Run(ctx) })
	group.Go(func() {
		for ctx.Err() == nil {
			work, err := relay.Once(ctx)
			if err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("memories outbox retry")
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
	group.Wait()
	return nil
}
