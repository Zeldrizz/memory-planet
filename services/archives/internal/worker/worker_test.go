package worker_test

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"memoryplanet/archives/internal/worker"
	"memoryplanet/archives/internal/workflow"
)

type unavailableExpiry struct {
	workflow.Repository
	started chan struct{}
	cancel  context.CancelFunc
	claims  int
}

func (r *unavailableExpiry) Expire(ctx context.Context) error {
	close(r.started)
	<-ctx.Done()
	return ctx.Err()
}

func (r *unavailableExpiry) ClaimNext(ctx context.Context) (*workflow.Lease, error) {
	<-r.started
	r.claims++
	r.cancel()
	return nil, nil
}

func TestExpiryCannotBlockIndependentWorkQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		repository := &unavailableExpiry{started: make(chan struct{}), cancel: cancel}
		logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
		_ = worker.Run(ctx, workflow.Coordinator{Repository: repository}, logger)
		if repository.claims != 1 || ctx.Err() != context.Canceled {
			t.Fatal("expiry prevented the independent worker from claiming", repository.claims, ctx.Err())
		}
	})
}
