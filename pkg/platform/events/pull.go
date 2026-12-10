package events

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"memoryplanet/platform/diagnostics"
)

// RunPull uses only an operator-prepared durable subscription. Batches and
// per-delivery deadlines are bounded; cancellation never acknowledges work
// whose SQL effect has not committed. Broker redelivery remains at-least-once.
func RunPull(ctx context.Context, js jetstream.JetStream, name string, inbox Consumer, logger *slog.Logger) error {
	if js == nil || logger == nil || name == "" || inbox.Store == nil || inbox.Effect == nil {
		return errors.New("pull consumer dependencies required")
	}
	consumer, err := js.Consumer(ctx, StreamName(inbox.Epoch), name)
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		batch, err := consumer.Fetch(32, jetstream.FetchMaxWait(time.Second))
		if err == nil {
			for message := range batch.Messages() {
				step, stop := context.WithTimeout(ctx, 400*time.Millisecond)
				processErr := inbox.Process(step, message)
				stop()
				if processErr != nil && ctx.Err() == nil {
					logger.With(diagnostics.Cause(processErr)).Warn("event delivery retry", "consumer", name)
				}
			}
			err = batch.Error()
		}
		if err != nil && ctx.Err() == nil && !errors.Is(err, jetstream.ErrNoMessages) {
			logger.With(diagnostics.Cause(err)).Warn("event subscription retry", "consumer", name)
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
