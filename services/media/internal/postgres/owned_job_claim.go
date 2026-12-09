package postgres

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (s *Store) claimOwnedMediaJob(ctx context.Context, owner, id string, kinds []string, role string) (*jobs.Job, error) {
	var job jobs.Job
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `WITH expired AS (
            UPDATE app.jobs SET state='FAILED',last_error_code='lease_expired',lease_until=NULL,updated_at=now()
            WHERE owner_id=$1 AND id=$2 AND kind=ANY($3::text[]) AND state='RUNNING'
              AND lease_until<clock_timestamp() AND attempt_count>=max_attempts RETURNING id,lease_token
          ) UPDATE app.job_attempts a SET finished_at=now(),outcome='FAILED',error_code='lease_expired'
            FROM expired e WHERE a.job_id=e.id AND a.lease_token=e.lease_token AND a.finished_at IS NULL`, owner, id, kinds); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `WITH candidate AS (
            SELECT id FROM app.jobs WHERE id=$1 AND owner_id=$2 AND kind=ANY($3::text[])
              AND attempt_count<max_attempts
              AND ((state IN ('PENDING','RETRY_WAIT') AND available_at<=now()) OR (state='RUNNING' AND lease_until<clock_timestamp()))
            FOR UPDATE SKIP LOCKED
          ) UPDATE app.jobs j SET state='RUNNING',attempt_count=attempt_count+1,lease_token=$4::uuid,
            lease_until=clock_timestamp()+interval '90 seconds',heartbeat_at=clock_timestamp(),updated_at=now()
          FROM candidate c WHERE j.id=c.id
          RETURNING j.correlation_id::text,j.id::text,j.owner_id::text,j.kind,j.aggregate_type,j.aggregate_id::text,
            j.aggregate_generation,j.payload,j.sensitive_payload_encrypted,coalesce(j.sensitive_payload_key_id,''),
            j.lease_token::text,j.attempt_count,j.max_attempts`, id, owner, kinds, uuid.NewString()).Scan(
			&job.CorrelationID, &job.ID, &job.OwnerID, &job.Kind, &job.AggregateType, &job.AggregateID, &job.Generation, &job.Payload, &job.SensitivePayload, &job.SensitiveKeyID, &job.LeaseToken, &job.Attempt, &job.MaxAttempts)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !validOwnedMediaJob(job) || job.OwnerID != owner || job.ID != id || !slices.Contains(kinds, job.Kind) {
			return fault.New("dependency_unavailable")
		}
		if _, err = tx.Exec(ctx, `UPDATE app.job_attempts SET finished_at=now(),outcome='FAILED',error_code='lease_expired'
          WHERE job_id=$1 AND finished_at IS NULL`, job.ID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role) VALUES($1,$2,$3,$4)`, job.ID, job.Attempt, job.LeaseToken, role)
		return err
	})
	if err != nil {
		return nil, err
	}
	if job.ID == "" {
		return nil, nil
	}
	return &job, nil
}
