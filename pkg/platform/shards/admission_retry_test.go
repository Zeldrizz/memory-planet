package shards_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func TestAdmissionRetryAcceptsOnlyAProvenUnstartedRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	calls := 0
	err := shards.RetryAdmission(ctx, func(context.Context) error {
		calls++
		if calls == 1 {
			return fault.Wrap("dependency_unavailable", shards.ErrAdmissionRejected)
		}
		return nil
	})
	if err != nil || calls != 2 {
		t.Fatal("known admission not recovered", calls, err)
	}
	uncertain := errors.New("commit acknowledgement unknown")
	for _, failure := range []error{uncertain, fmt.Errorf("wrapped: %w", uncertain), &pgconn.PgError{Code: "40001"}, shards.ErrRouteUnavailable, shards.ErrBusy, errors.Join(shards.ErrAdmissionRejected, uncertain), fault.Wrap("dependency_unavailable", errors.Join(shards.ErrAdmissionRejected, uncertain))} {
		calls := 0
		err := shards.RetryAdmission(ctx, func(context.Context) error { calls++; return failure })
		if calls != 1 || !errors.Is(err, failure) || shards.IsAdmissionRejected(failure) {
			t.Fatal("a SQL, route or mixed unknown outcome was replayed", calls, err)
		}
	}
}

func TestAdmissionRetryRequiresAndRetainsCallerDeadline(t *testing.T) {
	calls := 0
	if err := shards.RetryAdmission(context.Background(), func(context.Context) error { calls++; return nil }); err == nil || calls != 0 {
		t.Fatal("unbounded retry accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	bounded, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	err := shards.RetryAdmission(bounded, func(context.Context) error { calls++; cancel(); return shards.ErrAdmissionRejected })
	if calls != 1 || !errors.Is(err, context.Canceled) {
		t.Fatal("admission escaped caller cancellation", calls, err)
	}
}

type cyclicAdmissionError struct{}

func (e *cyclicAdmissionError) Error() string { return "cyclic cause" }
func (e *cyclicAdmissionError) Unwrap() error { return e }
func TestAdmissionClassifierFailsClosedForMalformedTrees(t *testing.T) {
	if shards.IsAdmissionRejected(nil) || shards.IsAdmissionRejected(&cyclicAdmissionError{}) {
		t.Fatal("malformed error tree accepted")
	}
	if !shards.IsAdmissionRejected(errors.Join(shards.ErrAdmissionRejected, fmt.Errorf("wrapped: %w", shards.ErrAdmissionRejected))) {
		t.Fatal("homogeneous admission tree rejected")
	}
}
