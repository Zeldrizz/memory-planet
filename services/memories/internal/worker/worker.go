package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"golang.org/x/sync/errgroup"
	"memoryplanet/memories/internal/app"
	"memoryplanet/memories/internal/assetrefresh"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/jobs"
)

func Run(ctx context.Context, cfg config.Config, repo *app.Repositories, clients *app.Clients, logger *slog.Logger) error {
	brokerTLS, err := identitytls.Client(cfg.TLS, "nats")
	if err != nil {
		return err
	}
	connection, stream, err := events.Connect(cfg.NATSURL, nats.Secure(brokerTLS), nats.CustomInboxPrefix("_INBOX.memories"), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		logger.With(diagnostics.Cause(err)).Error("memories broker operation rejected")
	}))
	if err != nil {
		return err
	}
	defer connection.Close()
	outbox, err := events.NewRoutedOutbox(repo.Router)
	if err != nil {
		return err
	}
	relay := events.Relay{Repository: outbox, Producer: "memories", Epoch: cfg.Epoch, Publisher: events.JetStreamPublisher{Stream: stream}}
	// All short control jobs share one claim stream. Separate scanners per kind
	// compete for the same shards and can delay the journal prerequisite of a
	// cleanup action. Concurrency follows the configured connection budget.
	refresh := assetrefresh.Service{Repository: repo.Jobs, Identity: clients.Identity, Media: assetrefresh.HTTPMedia{RPC: clients.Media.RPC}}
	runner := jobs.Runner{Repo: repo.Jobs, Role: "memories-background", Concurrency: min(3, int(cfg.ShardOptions.MaxConnsPerShard)), Logger: logger, Handlers: map[string]jobs.Handler{
		assetrefresh.Kind: refresh.Run,
		"PRIVACY_JOURNAL": func(ctx context.Context, job jobs.Job) error {
			raw, err := repo.Jobs.JournalEnvelope(ctx, job)
			if err != nil {
				return err
			}
			receipt, err := clients.Journal.Append(ctx, raw)
			if err != nil {
				return err
			}
			return repo.Jobs.AcknowledgePrivacy(ctx, job, receipt)
		},
		"ECONOMY_COMMAND": func(ctx context.Context, job jobs.Job) error {
			port, err := repo.Economy.ForOwner(job.OwnerID)
			if err != nil {
				return err
			}
			return (economy.Coordinator{Repository: port, Media: clients.Media.RPC}).Once(ctx, job.AggregateID)
		},
		"ATTACHMENT_ACTION": func(ctx context.Context, job jobs.Job) error {
			port, err := repo.Actions.ForOwner(job.OwnerID)
			if err != nil {
				return err
			}
			return (attachment.ActionCoordinator{Repository: port, Media: attachment.HTTPActions{RPC: clients.Media.RPC}}).Once(ctx, job.AggregateID)
		},
		"UPLOAD_SAGA": func(ctx context.Context, job jobs.Job) error {
			port, err := repo.Uploads.ForOwner(job.OwnerID)
			if err != nil {
				return err
			}
			return (uploads.Coordinator{Repository: port, Media: clients.Media}).Once(ctx, job.AggregateID)
		},
	}}
	group, work := errgroup.WithContext(ctx)
	group.Go(func() error { return runner.Run(work) })
	group.Go(func() error { return repo.Requests.Run(work, logger) })
	group.Go(func() error { return repo.ResourceOwners.Run(work, logger) })
	group.Go(func() error { return runTrashExpiry(work, repo, logger) })
	group.Go(func() error { return runOutbox(work, relay, logger) })
	group.Go(func() error { return consumeMediaReady(work, stream, repo, cfg.Epoch, logger) })
	return group.Wait()
}

func runOutbox(ctx context.Context, relay events.Relay, logger *slog.Logger) error {
	for ctx.Err() == nil {
		work, err := relay.Once(ctx)
		if err != nil && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).Warn("memories outbox retry")
		}
		if work && err == nil {
			continue
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

func runTrashExpiry(ctx context.Context, repo *app.Repositories, logger *slog.Logger) error {
	for ctx.Err() == nil {
		expired, expiryErr := repo.Trash.Expire(ctx)
		finished, finishErr := repo.Trash.Finalize(ctx)
		if err := errors.Join(expiryErr, finishErr); err != nil && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).Warn("trash cleanup will retry")
		}
		if expired || finished {
			continue
		}
		timer := time.NewTimer(time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
