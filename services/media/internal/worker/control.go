package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"time"

	"github.com/nats-io/nats.go"
	"golang.org/x/sync/errgroup"
	"memoryplanet/media/internal/app"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/cancellation"
	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/deletion"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/quota"
	"memoryplanet/media/internal/replication"
	"memoryplanet/media/internal/s3store"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
)

func Control(ctx context.Context, cfg config.Config, repositories *app.Repositories, clients *app.Clients, blobs blob.Store, logger *slog.Logger) error {
	endpoint, err := url.Parse(cfg.NATSURL)
	if err != nil || endpoint.Scheme != "tls" || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.Path != "" {
		return errors.New("Media broker must be an explicit TLS origin")
	}
	safety := economy.DeletionGuard{Repository: repositories.Owner, Blobs: blobs}
	cleaner := storage.Cleaner{Repository: repositories.Owner, Blobs: blobs, Memories: clients.Memories.RPC, Safety: safety}
	results := processing.ResultDelivery{Repository: repositories.Owner, Identity: clients.Identity, Memories: clients.Memories.RPC}
	handlers := cleaner.Handlers()
	economizer := economy.Worker{Repository: repositories.Owner, Blobs: blobs, Memories: clients.Memories.RPC, Keys: cfg.Keys.Journal}
	handlers["MEDIA_ECONOMY"] = economizer.Run
	handlers["PRIVACY_JOURNAL"] = func(ctx context.Context, job jobs.Job) error {
		raw, err := repositories.Owner.JournalEnvelope(ctx, job)
		if err != nil {
			return err
		}
		receipt, err := clients.Journal.Append(ctx, raw)
		if err != nil {
			return err
		}
		return repositories.Owner.AcknowledgePrivacy(ctx, job, receipt)
	}

	accountCleaner := deletion.Cleaner{Repository: repositories.Owner, Blobs: blobs, Safety: safety}
	handlers["ACCOUNT_CLEANUP"] = accountCleaner.Run
	cancellations := cancellation.Service{Repository: repositories.Owner, Memories: clients.Memories.RPC, Actions: attachment.Service{
		Authority: attachment.HTTPAuthority{RPC: clients.Memories.RPC}, Repository: repositories.Owner, Epoch: cfg.Epoch}}
	handlers["UPLOAD_CANCEL"] = func(ctx context.Context, job jobs.Job) error {
		return cancellations.Once(ctx, job.AggregateID, job.OwnerID)
	}
	handlers["ASSET_RESULT"] = results.Send
	handlers["QUOTA_RECEIPT"] = func(ctx context.Context, job jobs.Job) error {
		reference, receipt, err := repositories.Owner.QuotaDeliveryFor(ctx, job.OwnerID, job.AggregateID)
		if err != nil {
			return err
		}
		return clients.Identity.RPC.Call(
			ctx,
			"PUT",
			"/internal/v1/admin/commands/"+receipt.CommandID+"/receipt?actor="+reference.ActorID,
			"",
			receipt,
			nil,
		)
	}

	runner := jobs.Runner{
		Repo:        repositories.Jobs,
		Role:        "media-control",
		Concurrency: 2,
		Logger:      logger,
		Handlers:    handlers,
	}

	tlsConfig, err := identitytls.Client(cfg.TLS, "nats")
	if err != nil {
		return err
	}
	connection, stream, err := events.Connect(cfg.NATSURL,
		nats.Secure(tlsConfig), nats.CustomInboxPrefix("_INBOX.media"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.With(diagnostics.Cause(err)).Error("media broker operation rejected")
		}),
	)
	if err != nil {
		return err
	}
	defer connection.Close()
	relay := events.Relay{Repository: repositories.Outbox, Producer: "media", Epoch: cfg.Epoch, Publisher: events.JetStreamPublisher{Stream: stream}}
	coordinator := quota.Coordinator{Repository: repositories.Owner, Identity: clients.Identity}
	reconciliation := storage.Reconciler{Repository: repositories.Inventory, Blobs: blobs, Safety: safety}

	group, work := errgroup.WithContext(ctx)
	if cfg.Replication != nil {
		copier := s3store.NewReplicationCopier(cfg.Storage, cfg.Replication.Storage)
		defer copier.Close()
		replica := replication.Worker{Repository: repositories.Replication, Copier: copier, Target: cfg.Replication.Target, Logger: logger, CopyTimeout: cfg.Replication.Timeout}
		group.Go(func() error { return replica.Run(work) })
	}
	group.Go(func() error { return runner.Run(work) })
	group.Go(func() error { return coordinator.Run(work, logger) })
	group.Go(func() error { return publish(work, relay, logger) })
	group.Go(func() error { return consumeBindings(work, stream, repositories, cfg.Epoch, logger) })
	group.Go(func() error {
		return periodically(work, func(ctx context.Context) {
			// Each repair receives a fresh deadline; an unavailable scan must
			// not consume the processing repair's entire opportunity.
			repair(ctx, "media upload reconciliation retry", repositories.Repairs.ReconcileUploads, logger)
			repair(ctx, "media failed processing reconciliation retry", repositories.Repairs.ReconcileFailedMedia, logger)
		})
	})
	group.Go(func() error {
		// Owner-led cleanup must continue while the global control primary
		// cannot serve S3 page cursors. Both loops have fixed concurrency.
		return periodically(work, func(ctx context.Context) { inventory(ctx, reconciliation, "RETIRED", logger) })
	})
	group.Go(func() error {
		return periodically(work, func(ctx context.Context) {
			inventory(ctx, reconciliation, "OBJECTS", logger)
			inventory(ctx, reconciliation, "MULTIPARTS", logger)
		})
	})
	return group.Wait()
}

func repair(ctx context.Context, message string, run func(context.Context) error, logger *slog.Logger) {
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := run(call); err != nil && ctx.Err() == nil {
		logger.With(diagnostics.Cause(err)).Warn(message)
	}
}

func inventory(ctx context.Context, reconciler storage.Reconciler, kind string, logger *slog.Logger) {
	if err := reconciler.Once(ctx, kind); err != nil && ctx.Err() == nil {
		logger.With(diagnostics.Cause(err)).Warn("media inventory retry", "kind", kind)
	}
}

func periodically(ctx context.Context, run func(context.Context)) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			run(ctx)
		}
	}
}

func publish(ctx context.Context, relay events.Relay, logger *slog.Logger) error {
	for ctx.Err() == nil {
		worked, err := relay.Once(ctx)
		if err != nil && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).Warn("media outbox retry")
		}
		if worked && err == nil {
			continue
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
