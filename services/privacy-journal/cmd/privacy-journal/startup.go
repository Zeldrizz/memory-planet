package main

import (
	"context"
	"errors"
	"sync/atomic"

	"memoryplanet/platform/runtimehealth"
)

// Diagnostics start before the durable index audit. Readiness remains closed
// until initialization succeeds; liveness does not restart healthy disk work.
func superviseJournal(ctx context.Context, diagnostics string,
	open func(context.Context) (journalRuntime, error),
	serve func(context.Context, journalRuntime) error,
) error {
	var current atomic.Pointer[journalRuntime]
	return runtimehealth.Run(ctx, diagnostics, func(ctx context.Context) error {
		storage := current.Load()
		if storage == nil {
			return errors.New("journal initialization in progress")
		}
		return storage.ready(ctx)
	}, func(ctx context.Context) error {
		storage, err := open(ctx)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return nil
			}
			return err
		}
		defer storage.close()
		if ctx.Err() != nil {
			return nil
		}
		current.Store(&storage)
		return serve(ctx, storage)
	})
}
