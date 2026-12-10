package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"memoryplanet/memories/internal/app"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/events"
)

func consumeMediaReady(ctx context.Context, js jetstream.JetStream, repo *app.Repositories, epoch string, logger *slog.Logger) error {
	delivery, err := events.NewRoutedInbox(repo.Router)
	if err != nil {
		return err
	}
	consumer, err := js.Consumer(ctx, events.StreamName(epoch), events.MemoriesMediaConsumerName)
	if err != nil {
		return err
	}
	inbox := events.Consumer{Store: delivery, Epoch: epoch, Effect: repo.Jobs.AssetReadyEvent}
	for ctx.Err() == nil {
		batch, err := consumer.Fetch(32, jetstream.FetchMaxWait(time.Second))
		if err == nil {
			for message := range batch.Messages() {
				step, stop := context.WithTimeout(ctx, 2*time.Second)
				processErr := inbox.Process(step, message)
				stop()
				if processErr != nil && ctx.Err() == nil {
					logger.With(diagnostics.Cause(processErr)).Warn("media ready event retry")
				}
			}
			err = batch.Error()
		}
		if err != nil && ctx.Err() == nil {
			logger.With(diagnostics.Cause(err)).Warn("media ready subscription retry")
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
	}
	return nil
}
