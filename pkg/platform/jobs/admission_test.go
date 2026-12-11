package jobs

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

type admissionAckRepository struct {
	*attemptRepository
	rejects    int
	calls      int
	firstDelay time.Duration
}

func (r *admissionAckRepository) admission() error {
	r.calls++
	if r.rejects > 0 {
		r.rejects--
		return fault.Wrap("dependency_unavailable", shards.ErrAdmissionRejected)
	}
	return nil
}
func (r *admissionAckRepository) Finish(ctx context.Context, job Job, state string) error {
	if err := r.admission(); err != nil {
		return err
	}
	return r.attemptRepository.Finish(ctx, job, state)
}
func (r *admissionAckRepository) Fail(ctx context.Context, job Job, code string, permanent bool, delay time.Duration) error {
	if r.firstDelay == 0 {
		r.firstDelay = delay
	} else if r.firstDelay != delay {
		panic("retry changed acknowledgement arguments")
	}
	if err := r.admission(); err != nil {
		return err
	}
	return r.attemptRepository.Fail(ctx, job, code, permanent, delay)
}

func TestJobAcknowledgementRecoversUnstartedAdmissionWithoutRerunningHandler(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed_handler=%t", failed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := &attemptRepository{}
				repo := &admissionAckRepository{attemptRepository: base, rejects: 1}
				observer := &attemptObserver{}
				handled := 0
				runner := runnerForAttempt(base, observer, func(context.Context, Job) error {
					handled++
					if failed {
						return fault.New("dependency_unavailable")
					}
					return nil
				})
				runner.Repo = repo
				runner.execute(t.Context(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 5})
				expected := "succeeded"
				if failed {
					expected = "retry"
				}
				if handled != 1 || repo.calls != 2 || observer.outcome != expected || base.finishes+base.failures != 1 {
					t.Fatalf("known admission lost acknowledgement: handled=%d calls=%d outcome=%s", handled, repo.calls, observer.outcome)
				}
			})
		})
	}
}

func TestJobAcknowledgementNeverReplaysSQLOrUncertainMixedOutcomes(t *testing.T) {
	uncertain := errors.New("commit acknowledgement unknown")
	for _, failure := range []error{uncertain, fmt.Errorf("wrapped: %w", uncertain), retryableSQLFailure{}, shards.ErrRouteUnavailable, shards.ErrBusy, errors.Join(shards.ErrAdmissionRejected, uncertain), fault.Wrap("dependency_unavailable", errors.Join(shards.ErrAdmissionRejected, uncertain))} {
		for _, failed := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				base := &attemptRepository{acknowledgeErr: failure}
				observer := &attemptObserver{}
				runner := runnerForAttempt(base, observer, func(context.Context, Job) error {
					if failed {
						return fault.New("dependency_unavailable")
					}
					return nil
				})
				runner.execute(t.Context(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 5})
				if base.finishes+base.failures != 1 || observer.outcome != "unacknowledged" {
					t.Fatal("uncertain or SQL acknowledgement was replayed")
				}
			})
		}
	}
}

func TestJobAdmissionRecoveryKeepsExistingFiveSecondAcknowledgementBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := &attemptRepository{}
		repo := &admissionAckRepository{attemptRepository: base, rejects: 1000}
		observer := &attemptObserver{}
		handled := 0
		runner := runnerForAttempt(base, observer, func(context.Context, Job) error { handled++; return nil })
		runner.Repo = repo
		start := time.Now()
		runner.execute(t.Context(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 5})
		if time.Since(start) != 5*time.Second || handled != 1 || observer.outcome != "unacknowledged" {
			t.Fatal("acknowledgement escaped its original budget", time.Since(start), handled, observer.outcome)
		}
	})
}

type heartbeatAdmissionRepository struct {
	*attemptRepository
	rejects int
	calls   int
}

func (r *heartbeatAdmissionRepository) Heartbeat(ctx context.Context, job Job) (bool, error) {
	r.calls++
	if r.rejects > 0 {
		r.rejects--
		return false, fault.Wrap("dependency_unavailable", shards.ErrAdmissionRejected)
	}
	return r.attemptRepository.Heartbeat(ctx, job)
}
func TestHealthyJobIsNotCancelledByOneUnstartedHeartbeatAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := &attemptRepository{}
		repo := &heartbeatAdmissionRepository{attemptRepository: base, rejects: 1}
		observer := &attemptObserver{}
		runner := runnerForAttempt(base, observer, func(ctx context.Context, _ Job) error {
			timer := time.NewTimer(15*time.Second + 100*time.Millisecond)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		})
		runner.Repo = repo
		runner.execute(t.Context(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 5})
		if repo.calls != 2 || base.heartbeats != 1 || observer.outcome != "succeeded" {
			t.Fatal("known heartbeat admission cancelled a healthy job", repo.calls, base.heartbeats, observer.outcome)
		}
	})
}
func TestHeartbeatAdmissionStillCancelsWhenItsFiveSecondBudgetExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := &attemptRepository{}
		repo := &heartbeatAdmissionRepository{attemptRepository: base, rejects: 1000}
		observer := &attemptObserver{}
		runner := runnerForAttempt(base, observer, func(ctx context.Context, _ Job) error { <-ctx.Done(); return ctx.Err() })
		runner.Repo = repo
		start := time.Now()
		runner.execute(t.Context(), Job{Kind: "MEDIA_IMAGE", Attempt: 1, MaxAttempts: 5})
		if time.Since(start) != 20*time.Second || repo.calls < 2 || base.heartbeats != 0 {
			t.Fatal("heartbeat escaped its existing renewal budget", time.Since(start), repo.calls)
		}
	})
}
