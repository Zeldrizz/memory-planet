package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/diagnostics"
)

func Run(ctx context.Context, c workflow.Coordinator, logger *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	// Expiry must continue while a long archive is streamed. An unavailable
	// expiry shard must not prevent the independent work queue from advancing.
	var expiry sync.WaitGroup
	expiry.Go(func() { expire(ctx, c, logger) })
	defer func() {
		cancel()
		expiry.Wait()
	}()

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			step, cancel := context.WithTimeout(ctx, 30*time.Minute)
			_, err := c.Once(step)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("archive workflow retry")
			}
		}
	}
}

func expire(ctx context.Context, c workflow.Coordinator, logger *slog.Logger) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			check, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := c.Repository.Expire(check)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("archive expiry retry")
			}
		}
	}
}
