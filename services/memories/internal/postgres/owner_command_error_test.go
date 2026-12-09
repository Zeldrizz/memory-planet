package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/platform/fault"
)

func TestOwnerCommandFailurePreservesCauseAndSafePhaseDiagnostics(t *testing.T) {
	var output bytes.Buffer
	private := errors.New("postgresql://private-user:private-password@private-host/db?payload=private-input")
	err := &ownerCommandFailure{phase: "lease_claim", cause: fault.Wrap("dependency_unavailable", private), release: context.DeadlineExceeded}
	if fault.Code(err) != "dependency_unavailable" || !errors.Is(err, private) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("failure causes lost")
	}
	logOwnerCommandFailure(slog.New(slog.NewJSONHandler(&output, nil)), err)
	var event map[string]any
	if json.Unmarshal(output.Bytes(), &event) != nil || event["phase"] != "lease_claim" || event["lease_release_failed"] != true || event["error_code"] != "dependency_unavailable" {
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
