package workflow

import (
	"context"
	"time"
)

type Heartbeats interface {
	Heartbeat(context.Context, Lease) (bool, error)
}

// WithLease cancels streaming/parser work when ownership is lost. Its caller
// still fences every publication in SQL; a live goroutine is not a receipt.
func WithLease(parent context.Context, j Lease, repository Heartbeats, fn func(context.Context) error) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(20 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				probe, stop := context.WithTimeout(ctx, 5*time.Second)
				ok, err := repository.Heartbeat(probe, j)
				stop()
				if err != nil || !ok {
					cancel()
					return
				}
			}
		}
	}()
	err := fn(ctx)
	cancel()
	<-done
	return err
}
