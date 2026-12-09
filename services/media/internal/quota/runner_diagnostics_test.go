package quota_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"memoryplanet/media/internal/quota"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

type diagnosticRepository struct {
	quota.WorkflowRepository
	operation, release error
}

func (r diagnosticRepository) ClaimQuota(context.Context, string) (*quota.Work, error) {
	return nil, r.operation
}

func (r diagnosticRepository) ReleaseQuota(context.Context, string) error { return r.release }

type cancellingLog struct {
	bytes.Buffer
	cancel context.CancelFunc
}

func (w *cancellingLog) Write(value []byte) (int, error) {
	n, err := w.Buffer.Write(value)
	w.cancel()
	return n, err
}

func TestCoordinatorLogsUnderlyingFailuresWithoutPrivateMessages(t *testing.T) {
	admission := fault.Wrap("dependency_unavailable", shards.ErrAdmissionRejected)
	for _, tc := range []struct {
		name, primaryType  string
		operation, release error
		secondary          bool
	}{
		{name: "operation", operation: admission, primaryType: "*fault.Error"},
		{name: "release", release: admission, primaryType: "*fault.Error"},
		{name: "separate failures", operation: errors.New("private-token-must-not-be-logged"), release: admission, primaryType: "*errors.errorString", secondary: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			output := &cancellingLog{cancel: cancel}
			logger := slog.New(slog.NewJSONHandler(output, nil))
			repository := diagnosticRepository{operation: tc.operation, release: tc.release}
			if err := (quota.Coordinator{Repository: repository, Identity: failingIdentity{}}).Run(ctx, logger); err != nil {
				t.Fatal(err)
			}
			var record struct {
				Cause struct {
					Type  string   `json:"type"`
					Chain []string `json:"chain"`
				} `json:"cause"`
				ReleaseCause struct {
					Chain []string `json:"chain"`
				} `json:"lease_release_cause"`
				Phase           string `json:"phase"`
				OperationFailed bool   `json:"operation_failed"`
				ReleaseFailed   bool   `json:"lease_release_failed"`
			}
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(output.String(), "private-token-must-not-be-logged") || record.Cause.Type != tc.primaryType || record.Phase != "claim" || record.OperationFailed != (tc.operation != nil) || record.ReleaseFailed != (tc.release != nil) {
				t.Fatal("step failure hides the underlying cause or exposes its message", output.String())
			}
			chain := record.Cause.Chain
			if tc.secondary {
				chain = record.ReleaseCause.Chain
			}
			if !strings.Contains(strings.Join(chain, " "), "*shards.rejectedAdmission") {
				t.Fatal("known pre-SQL admission rejection is not visible", output.String())
			}
		})
	}
}
