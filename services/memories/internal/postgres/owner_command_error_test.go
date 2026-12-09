package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

func TestOwnerCommandFailurePreservesCauseAndSafePhaseDiagnostics(t *testing.T) {
	var output bytes.Buffer
	private := errors.New("postgresql://private-user:private-password@private-host/db?payload=private-input")
	err := &ownerCommandFailure{phase: "lease_claim", cause: fault.Wrap("dependency_unavailable", errors.Join(private, shards.ErrBusy)), release: context.DeadlineExceeded}
	if fault.Code(err) != "dependency_unavailable" || !errors.Is(err, private) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("failure causes lost")
	}
	logOwnerCommandFailure(slog.New(slog.NewJSONHandler(&output, nil)), err)
	var event map[string]any
	if json.Unmarshal(output.Bytes(), &event) != nil || event["phase"] != "lease_claim" || event["lease_release_failed"] != true || event["error_code"] != "dependency_unavailable" || event["admission_busy"] != true || event["route_unavailable"] != false {
		t.Fatal("missing safe failure fields", output.String())
	}
	for _, value := range []string{"private-user", "private-password", "private-host", "private-input"} {
		if strings.Contains(output.String(), value) {
			t.Fatal("private error text logged")
		}
	}
}
func TestClosedDriverConnectionIsTemporaryUnavailabilityWithoutWriteReplay(t *testing.T) {
	err := routedError(fmt.Errorf("failed acknowledgement: %w", pgconn.ErrConnClosed))
	if fault.Code(err) != "dependency_unavailable" || !errors.Is(err, pgconn.ErrConnClosed) {
		t.Fatal("closed connection misclassified", err)
	}
}

func TestOwnerAdmissionRetriesOnlyRejectedRoots(t *testing.T) {
	attempts := 0
	err := retryOwnerAdmission(t.Context(), func(context.Context) error {
		attempts++
		if attempts == 1 {
			return fault.Wrap("dependency_unavailable", shards.ErrAdmissionRejected)
		}
		return nil
	})
	if err != nil || attempts != 2 {
		t.Fatal(attempts, err)
	}
	for _, failure := range []error{pgconn.ErrConnClosed, io.EOF, &pgconn.PgError{Code: "40001"}, shards.ErrRouteUnavailable, fault.New("state_conflict"),
		fault.Wrap("dependency_unavailable", pgconn.ErrConnClosed), fault.Wrap("dependency_unavailable", io.EOF),
		fault.Wrap("dependency_unavailable", &pgconn.PgError{Code: "40001"}), fault.Wrap("dependency_unavailable", shards.ErrRouteUnavailable)} {
		attempts = 0
		err := retryOwnerAdmission(t.Context(), func(context.Context) error { attempts++; return failure })
		if attempts != 1 || !errors.Is(err, failure) {
			t.Fatal("uncertain or failed write retried", attempts, err)
		}
	}
}
func TestOwnerAdmissionRetryUsesTheExistingCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	attempts := 0
	err := retryOwnerAdmission(ctx, func(context.Context) error {
		attempts++
		cancel()
		return fault.Wrap("dependency_unavailable", shards.ErrAdmissionRejected)
	})
	if attempts != 1 || !errors.Is(err, context.Canceled) || fault.Code(err) != "dependency_unavailable" {
		t.Fatal(attempts, err)
	}
}

func TestOwnerAdmissionDoesNotRetryMixedUnknownWriteOutcome(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	unknown := errors.Join(shards.ErrAdmissionRejected, io.EOF)
	calls := 0
	err := retryOwnerAdmission(ctx, func(context.Context) error { calls++; return fault.Wrap("dependency_unavailable", unknown) })
	if calls != 1 || !errors.Is(err, unknown) {
		t.Fatal("mixed uncertain write was retried", calls, err)
	}
}
