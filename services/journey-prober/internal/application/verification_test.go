package application

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/runner"
	"memoryplanet/platform/journey"
)

type recoveryCleanup struct {
	runner.Mutations
	err      error
	calls    int
	released bool
}

func (r *recoveryCleanup) Reconcile(context.Context, journey.Scenario) (*pending.Plan, error) {
	r.calls++
	if r.err != nil {
		return nil, r.err
	}
	if r.calls == 1 {
		return nil, pending.ErrPending
	}
	return &pending.Plan{Closed: true}, nil
}

func (r *recoveryCleanup) Release(plan pending.Plan) error {
	r.released = plan.Closed
	return nil
}

func TestRecoveryCleanupWaitsForDurableClosure(t *testing.T) {
	f := &recoveryCleanup{}
	if !cleanVerificationMutation(t.Context(), f, journey.Upload) || f.calls != 2 || !f.released {
		t.Fatal("delayed cleanup was not confirmed")
	}
	f = &recoveryCleanup{err: errors.New("unverified cleanup response")}
	if cleanVerificationMutation(t.Context(), f, journey.Upload) || f.calls != 1 || f.released {
		t.Fatal("failed cleanup was retried or released")
	}
}

func TestRecoveryVerificationUsesSeparateJournal(t *testing.T) {
	state := filepath.Join(t.TempDir(), "check")
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	annual := filepath.Join(state, "availability.db")
	if err := os.WriteFile(annual, []byte("annual history"), 0600); err != nil {
		t.Fatal(err)
	}
	journal, err := verificationJournal(state)
	if err != nil || journal != filepath.Join(state, "recovery-mutations.db") {
		t.Fatal("unexpected recovery journal", journal, err)
	}
	if content, err := os.ReadFile(annual); err != nil || string(content) != "annual history" {
		t.Fatal("verification opened annual history", err)
	}
}
