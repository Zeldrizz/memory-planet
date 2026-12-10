package worker

import (
	"context"
	"log/slog"

	"github.com/nats-io/nats.go/jetstream"
	"memoryplanet/memories/internal/app"
	"memoryplanet/platform/events"
)

func consumeMediaReady(ctx context.Context, js jetstream.JetStream, repo *app.Repositories, epoch string, logger *slog.Logger) error {
	inbox, err := events.NewRoutedInbox(repo.Router)
	if err != nil {
		return err
	}
	return events.RunPull(ctx, js, events.MemoriesMediaConsumerName, events.Consumer{
		Store: inbox, Epoch: epoch, Effect: repo.Jobs.AssetReadyEvent,
	}, logger)
}
