package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"memoryplanet/platform/fault"
)

type attemptRepository struct {
	heartbeats            int
	finishes              int
	failures              int
	code                  string
	permanent             bool
	delay                 time.Duration
	acknowledgeErr        error
	heartbeatErr          error
	loseLease             bool
	acknowledgementActive bool
}

func (r *attemptRepository) Claim(context.Context, []string, string) (*Job, error) {
	panic("execute must not claim another job")
}

func (r *attemptRepository) Heartbeat(context.Context, Job) (bool, error) {
	r.heartbeats++
	return !r.loseLease, r.heartbeatErr
}

func (r *attemptRepository) Finish(ctx context.Context, _ Job, _ string) error {
	r.finishes++
	r.acknowledgementActive = ctx.Err() == nil
	return r.acknowledgeErr
}

func (r *attemptRepository) Fail(
	ctx context.Context,
	_ Job,
	code string,
	permanent bool,
	delay time.Duration,
) error {
	r.failures++
	r.code, r.permanent, r.delay = code, permanent, delay
	r.acknowledgementActive = ctx.Err() == nil
	return r.acknowledgeErr
}

type attemptObserver struct {
	started, finished int
	outcome           string
}

func (o *attemptObserver) Started(string) { o.started++ }

func (o *attemptObserver) Finished(_ string, outcome string, _ time.Duration) {
	o.finished++
	o.outcome = outcome
}

func (*attemptObserver) ClaimFailed() {}

type retryableSQLFailure struct{}

func (retryableSQLFailure) Error() string { return "private dependency detail" }

func (retryableSQLFailure) SQLState() string { return "40001" }

func runnerForAttempt(repo *attemptRepository, observer *attemptObserver, handler Handler) *Runner {
	return &Runner{
		Repo:     repo,
		Observer: observer,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Handlers: map[string]Handler{"MEDIA_IMAGE": handler},
	}
}

func TestExecuteRecordsAttemptOutcome(t *testing.T) {
	cases := []struct {
		name           string
		handlerErr     error
		acknowledgeErr error
		attempt        int
		outcome, code  string
		permanent      bool
	}{
		{name: "success", attempt: 2, outcome: "succeeded"},
		{
			name:       "retry dependency",
			handlerErr: errors.New("private detail"),
			attempt:    2,
			outcome:    "retry",
			code:       "dependency_unavailable",
		},
		{
			name:       "application code",
			handlerErr: fault.New("quota_exceeded"),
			attempt:    2,
			outcome:    "retry",
			code:       "quota_exceeded",
		},
		{
			name:       "wrapped SQL state",
			handlerErr: fmt.Errorf("wrapped: %w", retryableSQLFailure{}),
			attempt:    2,
			outcome:    "retry",
			code:       "database_40001",
		},
		{
			name:       "permanent",
			handlerErr: fmt.Errorf("wrapped: %w", PermanentError{Code: "invalid_media"}),
			attempt:    2,
			outcome:    "failed",
			code:       "invalid_media",
			permanent:  true,
		},
		{
			name:       "exhausted",
			handlerErr: errors.New("unavailable"),
			attempt:    6,
			outcome:    "failed",
			code:       "dependency_unavailable",
		},
		{
			name:           "finish not acknowledged",
			acknowledgeErr: errors.New("lease lost"),
			attempt:        2,
			outcome:        "unacknowledged",
		},
		{
			name:           "retry not acknowledged",
			handlerErr:     errors.New("unavailable"),
			acknowledgeErr: errors.New("lease lost"),
			attempt:        2,
			outcome:        "unacknowledged",
			code:           "dependency_unavailable",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo := &attemptRepository{acknowledgeErr: tc.acknowledgeErr}
				observer := &attemptObserver{}
				runner := runnerForAttempt(
					repo,
					observer,
					func(context.Context, Job) error { return tc.handlerErr },
				)
				runner.execute(
					context.Background(),
					Job{Kind: "MEDIA_IMAGE", Attempt: tc.attempt, MaxAttempts: 6},
				)
				if observer.started != 1 || observer.finished != 1 || observer.outcome != tc.outcome {
					t.Fatalf("observer = %+v; want outcome %s", observer, tc.outcome)
				}
				if !repo.acknowledgementActive || repo.finishes+repo.failures != 1 {
					t.Fatalf("acknowledgement must use a live context exactly once: %+v", repo)
				}
				if tc.handlerErr == nil {
					if repo.finishes != 1 {
						t.Fatal("success was not acknowledged")
					}
					return
				}
				if repo.failures != 1 || repo.code != tc.code || repo.permanent != tc.permanent {
					t.Fatalf("failure = %+v; want code %s, permanent %v", repo, tc.code, tc.permanent)
				}
				backoff := time.Duration(1<<min(tc.attempt, 5)) * time.Second
				if repo.delay < backoff || repo.delay >= backoff+time.Second {
					t.Fatalf("retry delay %v outside [%v, %v)", repo.delay, backoff, backoff+time.Second)
				}
			})
		})
	}
}

func TestExecuteLeavesLeaseForRecoveryOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		repo := &attemptRepository{}
		observer := &attemptObserver{}
		runner := runnerForAttempt(repo, observer, func(ctx context.Context, _ Job) error {
			cancel()
			<-ctx.Done()
			return ctx.Err()
		})
		runner.execute(ctx, Job{Kind: "MEDIA_IMAGE"})
		if repo.finishes != 0 || repo.failures != 0 || observer.outcome != "interrupted" {
			t.Fatalf("shutdown must leave the attempt recoverable: repo=%+v observer=%+v", repo, observer)
		}
	})
}

func TestExecuteCancelsHandlerWhenLeaseCannotBeRenewed(t *testing.T) {
	for _, dependencyFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("heartbeat_error=%t", dependencyFailure), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo := &attemptRepository{loseLease: true, acknowledgeErr: errors.New("lease fenced")}
				if dependencyFailure {
					repo.heartbeatErr = errors.New("database unavailable")
				}
				observer := &attemptObserver{}
				runner := runnerForAttempt(repo, observer, func(ctx context.Context, _ Job) error {
					<-ctx.Done()
					return ctx.Err()
				})
				started := time.Now()
				runner.execute(context.Background(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 6})
				if time.Since(started) != 15*time.Second || repo.heartbeats != 1 {
					t.Fatalf("handler did not stop after the failed heartbeat: %+v", repo)
				}
				if repo.finishes != 0 || repo.failures != 1 || observer.outcome != "unacknowledged" {
					t.Fatalf("lease loss was reported as success: repo=%+v observer=%+v", repo, observer)
				}
			})
		})
	}
}

func TestExecuteStopsHeartbeatAfterSuccessfulLongTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := &attemptRepository{}
		observer := &attemptObserver{}
		runner := runnerForAttempt(repo, observer, func(context.Context, Job) error {
			time.Sleep(31 * time.Second)
			return nil
		})
		runner.execute(context.Background(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 6})
		if repo.heartbeats != 2 || repo.finishes != 1 || observer.outcome != "succeeded" {
			t.Fatalf(
				"healthy lease was not renewed through completion: repo=%+v observer=%+v",
				repo,
				observer,
			)
		}
		time.Sleep(15 * time.Second)
		if repo.heartbeats != 2 {
			t.Fatal("heartbeat continued after the attempt finished")
		}
	})
}
