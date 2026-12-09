package quota

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"memoryplanet/platform/diagnostics"
)

// Run owns command recovery independently of the HTTP sender. Progress is
// retained after every step; cancellation leaves only a bounded lease behind.
func (c Coordinator) Run(ctx context.Context, logger *slog.Logger) error {
	if c.Repository == nil || c.Identity == nil || logger == nil {
		return errors.New("quota coordinator dependencies required")
	}
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 8*time.Second)
		worked, err := c.Once(call)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err == nil && worked {
			continue
		}
		interval := time.Second
		if err != nil {
			event := logger.With(diagnostics.Cause(err))
			var step *stepFailure
			if errors.As(err, &step) {
				event = event.With("phase", step.phase, "operation_failed", step.operation != nil, "lease_release_failed", step.release != nil)
			}
			event.Warn("media quota step failed")
			interval = 2 * time.Second
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}
