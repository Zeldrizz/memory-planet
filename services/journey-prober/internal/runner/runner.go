// Package runner schedules one bounded worker per fixed user journey.
package runner

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/platform/journey"
)

type Reads interface {
	Run(context.Context, journey.Scenario) (time.Duration, error)
}
type Mutations interface {
	Run(context.Context, journey.Scenario, time.Time) (pending.Outcome, error)
	Pending(journey.Scenario) (*pending.Plan, error)
	Reconcile(context.Context, journey.Scenario) (*pending.Plan, error)
	Release(pending.Plan) error
}
type Calendar interface {
	Record(journey.Scenario, time.Time, time.Time, bool) error
	Snapshot() (journey.Snapshot, error)
}

type Runner struct {
	Reads     Reads
	Mutations Mutations
	Calendar  Calendar
	Metrics   *Metrics
	Log       *slog.Logger
}

// NextSlot never claims a partially elapsed startup interval as a full probe.
func NextSlot(now time.Time) time.Time { return journey.SlotStart(now).Add(journey.Interval) }

func (r *Runner) Run(ctx context.Context) error {
	if r.Reads == nil || r.Mutations == nil || r.Calendar == nil || r.Metrics == nil || r.Log == nil {
		return errors.New("incomplete journey runner")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errorsOut := make(chan error, 6)
	var workers sync.WaitGroup
	for _, which := range journey.Scenarios() {
		workers.Go(func() {
			if err := r.worker(ctx, which); err != nil {
				errorsOut <- err
				cancel()
			}
		})
	}
	workers.Wait()
	select {
	case err := <-errorsOut:
		return err
	default:
		return nil
	}
}
func (r *Runner) worker(ctx context.Context, which journey.Scenario) error {
	if pending.ValidScenario(which) {
		cleanup, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := r.recover(cleanup, which)
		cancel()
		if err != nil && !isRecoveryWait(err) {
			return err
		}
	}
	next := NextSlot(time.Now())
	for {
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		slot := journey.SlotStart(time.Now())
		// Long pauses skip missed slots; their calendar denominator remains intact.
		// There is no catch-up queue and never a second worker for this scenario.
		if err := r.step(ctx, which, slot); err != nil {
			return err
		}
		next = slot.Add(journey.Interval)
		if !time.Now().Before(next) {
			next = NextSlot(time.Now())
		}
	}
}
func (r *Runner) step(ctx context.Context, which journey.Scenario, slot time.Time) error {
	action, cancel := context.WithDeadline(ctx, slot.Add(journey.Interval))
	defer cancel()
	if pending.ValidScenario(which) {
		ready, err := r.recover(action, which)
		if err != nil && !isRecoveryWait(err) {
			return err
		}
		if !ready {
			r.Metrics.blocked.WithLabelValues(string(which)).Inc()
			return r.record(which, slot, pending.Outcome{Finished: time.Now().UTC()}, false)
		}
	}
	var out pending.Outcome
	var err error
	if pending.ValidScenario(which) {
		out, err = r.Mutations.Run(action, which, slot)
	} else {
		out.Elapsed, err = r.Reads.Run(action, which)
		out.Measured = out.Elapsed > 0
		out.Success = err == nil
		out.Finished = time.Now().UTC()
	}
	if out.Finished.IsZero() {
		out.Finished = time.Now().UTC()
	}
	success := err == nil && out.Success && out.Finished.Before(slot.Add(journey.Interval))
	r.Metrics.Observe(which, out, success)
	if err != nil {
		r.Log.Warn("journey was unsuccessful", "scenario", string(which), "kind", failureKind(err))
	}
	if err = r.record(which, slot, out, success); err != nil {
		return err
	}
	if pending.ValidScenario(which) {
		// Cleanup is outside the action timer and cannot improve its result.
		// Its own short budget keeps one busy cleanup from creating a catch-up queue.
		cleanup, stop := context.WithTimeout(ctx, 5*time.Second)
		_, err = r.recover(cleanup, which)
		stop()
		if err != nil && !isRecoveryWait(err) {
			return err
		}
	}
	return nil
}
func (r *Runner) record(which journey.Scenario, slot time.Time, out pending.Outcome, success bool) error {
	now := time.Now().UTC()
	// If the process was suspended or the clock jumped forward, the omitted
	// interval is already bad by calendar. Do not backfill a fabricated success.
	if now.Sub(slot) >= 2*journey.Interval {
		return nil
	}
	return r.Calendar.Record(which, slot, out.Finished, success)
}
func (r *Runner) consume(p *pending.Plan) error {
	if p.Outcome == nil {
		return nil
	}
	now := time.Now().UTC()
	if now.Sub(p.Slot) >= 2*journey.Interval {
		return nil
	}
	snapshot, err := r.Calendar.Snapshot()
	if err != nil {
		return err
	}
	for _, last := range snapshot.Latest {
		// A prior durable observation wins, including a conservative failure after
		// an uncertain disk write. Recovery never upgrades or recounts that slot.
		if last.Scenario == p.Scenario && !last.Slot.Before(p.Slot) {
			return nil
		}
	}
	success := p.Outcome.Success && p.Outcome.Finished.Before(p.Slot.Add(journey.Interval))
	return r.Calendar.Record(p.Scenario, p.Slot, p.Outcome.Finished, success)
}
func (r *Runner) recover(ctx context.Context, which journey.Scenario) (bool, error) {
	p, err := r.Mutations.Pending(which)
	if err != nil {
		return false, err
	}
	r.Metrics.Pending(which, p, time.Now())
	if p == nil {
		return true, nil
	}
	if err = r.consume(p); err != nil {
		return false, err
	}
	closed, err := r.Mutations.Reconcile(ctx, which)
	if err != nil {
		return false, recoveryWait{err}
	}
	if closed == nil || !closed.Closed {
		return false, recoveryWait{pending.ErrPending}
	}
	if err = r.consume(closed); err != nil {
		return false, err
	}
	if err = r.Mutations.Release(*closed); err != nil {
		return false, err
	}
	r.Metrics.Pending(which, nil, time.Now())
	return true, nil
}

type recoveryWait struct{ error }

func (w recoveryWait) Unwrap() error { return w.error }

func isRecoveryWait(err error) bool { var wait recoveryWait; return errors.As(err, &wait) }
func failureKind(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(err, pending.ErrPending) {
		return "pending"
	}
	return "request_or_state"
}
