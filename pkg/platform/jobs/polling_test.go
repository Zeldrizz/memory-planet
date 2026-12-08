package jobs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

type pollingRepository struct {
	Repository
	cancel  context.CancelFunc
	failure bool
	times   []time.Time
}

func (r *pollingRepository) Claim(context.Context, []string, string) (*Job, error) {
	r.times = append(r.times, time.Now())
	if len(r.times) == 3 {
		r.cancel()
	}
	if r.failure {
		return nil, errors.New("fixture primary unavailable")
	}
	return nil, nil
}
func TestRunnerHonorsIdleAndFailurePollingIntervals(t *testing.T) {
	for _, failure := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo := &pollingRepository{cancel: cancel, failure: failure}
			runner := Runner{Repo: repo, Concurrency: 1, Handlers: map[string]Handler{"MAIL": func(context.Context, Job) error { return nil }},
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), PollInterval: 100 * time.Millisecond, ErrorInterval: 200 * time.Millisecond}
			if err := runner.Run(ctx); err != nil {
				t.Fatal(err)
			}
			interval := runner.PollInterval
			if failure {
				interval = runner.ErrorInterval
			}
			if len(repo.times) != 3 {
				t.Fatal("incorrect poll count", len(repo.times))
			}
			for i := 1; i < len(repo.times); i++ {
				if got := repo.times[i].Sub(repo.times[i-1]); got != interval {
					t.Fatal("incorrect retry cadence", got, interval)
				}
			}
		})
	}
}
