package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"memoryplanet/platform/fault"
)

func TestOwnerLeaseReleaseRetriesOnlyTransientFailuresWithinItsBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	attempts := 0
	err := retryOwnerLeaseRelease(ctx, func(context.Context) error {
		attempts++
		if attempts < 3 {
			return fault.New("dependency_unavailable")
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatal(attempts, err)
	}
	attempts = 0
	err = retryOwnerLeaseRelease(ctx, func(context.Context) error { attempts++; return fault.New("state_conflict") })
	if fault.Code(err) != "state_conflict" || attempts != 1 {
		t.Fatal("permanent failure retried", attempts, err)
	}
}

func TestOwnerLeaseReleaseStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	attempts := 0
	err := retryOwnerLeaseRelease(ctx, func(context.Context) error { attempts++; cancel(); return fault.New("dependency_unavailable") })
	if !errors.Is(err, context.Canceled) || attempts != 1 {
		t.Fatal(attempts, err)
	}
}
