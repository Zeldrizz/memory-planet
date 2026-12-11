package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"memoryplanet/identity/internal/postgres/queries"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (s *Store) Claim(ctx context.Context, kinds []string, role string) (*jobs.Job, error) {
	var job jobs.Job
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		q := queries.New(tx)
		blocked, err := q.LockRuntimeForWork(ctx)
		if err != nil {
			return err
		}
		if blocked {
			return pgx.ErrNoRows
		}
		if err = q.ExpireExhaustedJobs(ctx, kinds); err != nil {
			return err
		}
		row, err := q.ClaimJob(ctx, queries.ClaimJobParams{Kinds: kinds, Token: uuid.NewString()})
		if errors.Is(err, pgx.ErrNoRows) {
			// Commit exhaustion updates even when no next job is available.
			return nil
		}
		if err != nil {
			return err
		}
		job = jobs.Job{
			CorrelationID:    row.CorrelationID,
			ID:               row.ID,
			OwnerID:          row.OwnerID,
			Kind:             row.Kind,
			AggregateType:    row.AggregateType,
			AggregateID:      row.AggregateID,
			Generation:       row.AggregateGeneration,
			Payload:          row.Payload,
			SensitivePayload: row.SensitivePayloadEncrypted,
			SensitiveKeyID:   row.SensitiveKeyID,
			LeaseToken:       row.LeaseToken,
			Attempt:          int(row.AttemptCount),
			MaxAttempts:      int(row.MaxAttempts),
		}
		return q.InsertJobAttempt(
			ctx,
			queries.InsertJobAttemptParams{
				JobID:   job.ID,
				Attempt: row.AttemptCount,
				Token:   job.LeaseToken,
				Role:    role,
			},
		)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if job.ID == "" {
		return nil, nil
	}
	return &job, nil
}

func (s *Store) Heartbeat(ctx context.Context, job jobs.Job) (bool, error) {
	var n int64
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		n, err = queries.New(tx).
			HeartbeatJob(ctx, queries.HeartbeatJobParams{ID: job.ID, Token: job.LeaseToken, Generation: job.Generation})
		return err
	})
	return n == 1 && err == nil, err
}

func (s *Store) Finish(ctx context.Context, job jobs.Job, state string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		q := queries.New(tx)
		n, err := q.FinishJob(
			ctx,
			queries.FinishJobParams{
				ID:         job.ID,
				Token:      job.LeaseToken,
				Generation: job.Generation,
				State:      state,
			},
		)
		if err != nil {
			return err
		}
		if n != 1 {
			return fault.New("state_conflict")
		}
		return q.FinishJobAttempt(
			ctx,
			queries.FinishJobAttemptParams{
				ID:    job.ID,
				Token: job.LeaseToken,
				State: pgtype.Text{String: state, Valid: true},
			},
		)
	})
}

func (s *Store) Fail(
	ctx context.Context,
	job jobs.Job,
	code string,
	permanent bool,
	delay time.Duration,
) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		q := queries.New(tx)
		errorCode := pgtype.Text{String: code, Valid: true}
		n, err := q.FailJob(
			ctx,
			queries.FailJobParams{
				ID:           job.ID,
				Token:        job.LeaseToken,
				Generation:   job.Generation,
				Permanent:    permanent,
				DelaySeconds: delay.Seconds(),
				ErrorCode:    errorCode,
			},
		)
		if err != nil {
			return err
		}
		if n != 1 {
			return fault.New("state_conflict")
		}
		return q.FailJobAttempt(
			ctx,
			queries.FailJobAttemptParams{ID: job.ID, Token: job.LeaseToken, ErrorCode: errorCode},
		)
	})
}

var _ jobs.Repository = (*Store)(nil)
