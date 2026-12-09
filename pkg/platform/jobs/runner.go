// Package jobs runs bounded at-least-once work. Durable leases and publication fencing
// are implemented by the repository, never by an in-memory ownership assumption.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/telemetry"
)

type Job struct {
	CorrelationID    string
	ID               string
	OwnerID          string
	Kind             string
	AggregateType    string
	AggregateID      string
	Generation       int64
	Payload          json.RawMessage
	SensitivePayload []byte
	SensitiveKeyID   string
	LeaseToken       string
	Attempt          int
	MaxAttempts      int
}

type Repository interface {
	Claim(context.Context, []string, string) (*Job, error)
	Heartbeat(context.Context, Job) (bool, error)
	Finish(context.Context, Job, string) error
	Fail(context.Context, Job, string, bool, time.Duration) error
}

type Handler func(context.Context, Job) error
type PermanentError struct{ Code string }

func (e PermanentError) Error() string { return e.Code }

type Observer interface {
	Started(string)
	Finished(string, string, time.Duration)
	ClaimFailed()
}

type Runner struct {
	// PollInterval and ErrorInterval bound scheduling latency when one scan
	// covers only a window of a physical shard map. Zero uses local defaults.
	PollInterval  time.Duration
	ErrorInterval time.Duration
	Observer      Observer
	Repo          Repository
	Handlers      map[string]Handler
	Concurrency   int
	Role          string
	Logger        *slog.Logger
}

func (r *Runner) Run(ctx context.Context) error {
	for _, interval := range []time.Duration{r.PollInterval, r.ErrorInterval} {
		if interval != 0 && (interval < 10*time.Millisecond || interval > time.Minute) {
			return errors.New("job polling interval outside allowed range")
		}
	}
	if r.Observer == nil {
		r.Observer = telemetry.Default()
	}
	kinds := make([]string, 0, len(r.Handlers))
	for kind := range r.Handlers {
		kinds = append(kinds, kind)
	}
	var group sync.WaitGroup
	for range r.Concurrency {
		group.Go(func() { r.loop(ctx, kinds) })
	}
	group.Wait()
	return nil
}

func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func intervalOr(configured, fallback time.Duration) time.Duration {
	if configured == 0 {
		return fallback
	}
	return configured
}

func (r *Runner) loop(ctx context.Context, kinds []string) {
	for ctx.Err() == nil {
		job, err := r.Repo.Claim(ctx, kinds, r.Role)
		if err != nil {
			r.Logger.With(diagnostics.Cause(err)).Error("job claim failed", "role", r.Role)
			if r.Observer != nil {
				r.Observer.ClaimFailed()
			}
			if !wait(ctx, intervalOr(r.ErrorInterval, 2*time.Second)) {
				return
			}
			continue
		}
		if job == nil {
			if !wait(ctx, intervalOr(r.PollInterval, time.Second)) {
				return
			}
			continue
		}
		r.execute(ctx, *job)
	}
}

func (r *Runner) execute(parent context.Context, job Job) {
	parent = correlation.With(parent, job.CorrelationID)
	parent, span := telemetry.Start(parent, "")
	logger := r.Logger.With(
		"correlation_id",
		correlation.From(parent),
		"trace_id",
		span.TraceID,
		"span_id",
		span.ID,
	)
	observedAt := time.Now()
	outcome := "interrupted"
	if r.Observer != nil {
		r.Observer.Started(job.Kind)
		defer func() { r.Observer.Finished(job.Kind, outcome, time.Since(observedAt)) }()
	}

	ctx, cancel := context.WithTimeout(parent, 30*time.Minute)
	defer cancel()
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		r.maintainLease(ctx, job, cancel, logger)
	}()
	startedAt := time.Now()
	handlerErr := r.Handlers[job.Kind](ctx, job)
	cancel()
	<-heartbeatDone
	ackCtx, cancelAck := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
	defer cancelAck()
	if parent.Err() != nil {
		// Leave the lease to expire so another worker can recover.
		return
	}
	outcome = r.recordAttempt(ackCtx, job, handlerErr, startedAt, logger)
}

func (r *Runner) maintainLease(
	ctx context.Context,
	job Job,
	cancel context.CancelFunc,
	logger *slog.Logger,
) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			heartbeatCtx, cancelHeartbeat := context.WithTimeout(ctx, 5*time.Second)
			var alive bool
			err := shards.RetryAdmission(heartbeatCtx, func(ctx context.Context) error {
				var err error
				alive, err = r.Repo.Heartbeat(ctx, job)
				return err
			})
			cancelHeartbeat()
			if err != nil || !alive {
				if err != nil {
					logger.With(diagnostics.Cause(err)).
						Warn("job heartbeat failed", "job_id", job.ID, "kind", job.Kind)
				} else {
					logger.Warn("job lease lost", "job_id", job.ID, "kind", job.Kind)
				}
				cancel()
				return
			}
		}
	}
}

// recordAttempt uses a separate acknowledgement context after the handler has
// stopped. The repository still fences every update by the current lease token.
func (r *Runner) recordAttempt(
	ackCtx context.Context,
	job Job,
	handlerErr error,
	startedAt time.Time,
	logger *slog.Logger,
) (outcome string) {
	if handlerErr == nil {
		outcome = "succeeded"
		finishErr := shards.RetryAdmission(ackCtx, func(ctx context.Context) error {
			return r.Repo.Finish(ctx, job, "SUCCEEDED")
		})
		if finishErr != nil {
			outcome = "unacknowledged"
			logger.With(diagnostics.Cause(finishErr)).
				Warn("job completion not acknowledged",
					"kind", job.Kind, "job_id", job.ID,
					"admission_busy", errors.Is(finishErr, shards.ErrBusy),
					"route_unavailable", errors.Is(finishErr, shards.ErrRouteUnavailable),
				)
		} else {
			logger.Info(
				"job completed",
				"job_id", job.ID,
				"kind", job.Kind,
				"duration_ms", time.Since(startedAt).Milliseconds(),
			)
		}
		return
	}
	code, permanent := classifyFailure(handlerErr)

	delay := time.Duration(1<<min(job.Attempt, 5))*time.Second +
		time.Duration(rand.IntN(1000))*time.Millisecond
	outcome = "retry"
	if permanent || job.Attempt >= job.MaxAttempts {
		outcome = "failed"
	}
	failErr := shards.RetryAdmission(ackCtx, func(ctx context.Context) error {
		return r.Repo.Fail(ctx, job, code, permanent, delay)
	})
	if failErr != nil {
		outcome = "unacknowledged"
		logger.With(diagnostics.Cause(failErr)).
			Warn("job failure update not acknowledged",
				"kind", job.Kind, "job_id", job.ID,
				"admission_busy", errors.Is(failErr, shards.ErrBusy),
				"route_unavailable", errors.Is(failErr, shards.ErrRouteUnavailable),
			)
	}
	logger.With(diagnostics.Cause(handlerErr)).Warn(
		"job attempt failed",
		"job_id", job.ID,
		"kind", job.Kind,
		"attempt", job.Attempt,
		"error_code", code,
		"duration_ms", time.Since(startedAt).Milliseconds(),
	)
	return outcome
}

// classifyFailure records stable codes instead of dependency messages, which
// may contain SQL or credentials.
func classifyFailure(err error) (string, bool) {
	code, permanent := "dependency_unavailable", false
	if applicationCode := fault.Code(err); applicationCode != "internal_error" {
		code = applicationCode
	}
	var sqlState interface{ SQLState() string }
	if errors.As(err, &sqlState) {
		code = "database_" + sqlState.SQLState()
	}
	var terminal PermanentError
	if errors.As(err, &terminal) {
		code = terminal.Code
		permanent = true
	}
	return code, permanent
}
