package worker

import (
	"context"
	"log/slog"
	"time"

	"memoryplanet/archives/internal/workflow"
	"memoryplanet/platform/diagnostics"
)

func Run(ctx context.Context, c workflow.Coordinator, logger *slog.Logger) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			step, cancel := context.WithTimeout(ctx, 30*time.Minute)
			err := c.Repository.Expire(step)
			if err == nil {
				_, err = c.Step(step, "")
			}
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.With(diagnostics.Cause(err)).Warn("archive workflow retry")
			}
		}
	}
}
