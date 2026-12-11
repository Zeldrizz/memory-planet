package application

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/journey-prober/internal/runner"
	"memoryplanet/journey-prober/internal/scenario"
	"memoryplanet/platform/journey"
)

var ErrVerification = errors.New("one or more recovery journeys failed")

// VerifyRecovery runs each journey once against the configured HTTPS origin.
// Pending mutations use a dedicated journal so interruption remains recoverable.
// This command never imports observations into the annual availability ledger.
func VerifyRecovery(ctx context.Context, c Config, f Fixture, revoked RevokedFixture, state string, log *slog.Logger) error {
	if err := revoked.validate(c, f); err != nil {
		return err
	}
	owner, reader, err := Clients(c)
	if err != nil {
		return err
	}
	defer owner.Close()
	defer reader.Close()

	reads, err := scenario.NewReads(owner, f.Baseline)
	if err != nil {
		return err
	}
	access, cancel := context.WithTimeout(ctx, journey.Interval)
	err = checkRestoredRevocation(access, owner, reader, revoked)
	cancel()
	if err != nil {
		log.Error("saved revocation check failed")
		return err
	}
	log.Info("saved revocation verified")

	path, err := verificationJournal(state)
	if err != nil {
		return err
	}
	mutations, err := scenario.OpenMutations(path, owner, reader, f.Baseline, f.Mutations)
	if err != nil {
		return err
	}
	defer mutations.Close()

	passed := true
	for _, which := range journey.Scenarios() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var result verificationResult
		if pending.ValidScenario(which) {
			result = verifyMutation(ctx, mutations, which)
		} else {
			action, cancel := context.WithTimeout(ctx, journey.Interval)
			elapsed, err := reads.Run(action, which)
			cancel()
			result = verificationResult{elapsed: elapsed, passed: err == nil}
		}
		log.Info("recovery journey checked", "scenario", string(which), "passed", result.passed,
			"elapsed_ms", result.elapsed.Milliseconds(), "cleanup_pending", result.cleanupPending)
		passed = passed && result.passed && !result.cleanupPending
	}
	if !passed {
		return ErrVerification
	}
	return nil
}

type verificationResult struct {
	elapsed        time.Duration
	passed         bool
	cleanupPending bool
}

func verifyMutation(ctx context.Context, mutations runner.Mutations, which journey.Scenario) verificationResult {
	if !cleanVerificationMutation(ctx, mutations, which) {
		return verificationResult{cleanupPending: true}
	}

	// Start at a full interval, as the ordinary runner does. The mutation
	// journal uses this interval to recognize and recover an interrupted run.
	slot := runner.NextSlot(time.Now())
	timer := time.NewTimer(time.Until(slot))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return verificationResult{}
	case <-timer.C:
	}
	action, cancel := context.WithDeadline(ctx, slot.Add(journey.Interval))
	out, err := mutations.Run(action, which, slot)
	cancel()
	return verificationResult{
		elapsed:        out.Elapsed,
		passed:         err == nil && out.Success && out.Finished.Before(slot.Add(journey.Interval)),
		cleanupPending: !cleanVerificationMutation(ctx, mutations, which),
	}
}

func cleanVerificationMutation(ctx context.Context, mutations runner.Mutations, which journey.Scenario) bool {
	cleanup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		closed, err := mutations.Reconcile(cleanup, which)
		if err == nil {
			return closed == nil || closed.Closed && mutations.Release(*closed) == nil
		}
		var status *publicapi.Error
		if !errors.Is(err, pending.ErrPending) &&
			!(errors.As(err, &status) && status.Kind == publicapi.Status && status.Status == 503) {
			return false
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-cleanup.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

func verificationJournal(directory string) (string, error) {
	if directory == "" {
		return "", ErrState
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return "", ErrState
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return "", ErrState
	}
	return filepath.Join(directory, "recovery-mutations.db"), nil
}
