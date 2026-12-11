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

// Older derivative allocations stay charged until confirmed absent. Hold the
// migrated job without spending attempts while the control worker cleans up.
const codecCleanupComplete = `(
	j.aggregate_type<>'asset'
	OR NOT EXISTS(SELECT FROM app.blob_objects b
	  WHERE b.retirement_id=j.id AND b.owner_id=j.owner_id AND b.asset_id=j.aggregate_id
	    AND b.purpose='VARIANT' AND b.state IN ('RETIRED','DELETE_CLAIMED')
	)
)`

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
            SELECT j.id FROM app.jobs j WHERE j.id=$1 AND j.owner_id=$2 AND j.kind=ANY($3::text[])
              AND j.attempt_count<j.max_attempts AND `+codecCleanupComplete+`
              AND ((j.state IN ('PENDING','RETRY_WAIT') AND j.available_at<=now()) OR (j.state='RUNNING' AND j.lease_until<clock_timestamp()))
            FOR UPDATE OF j SKIP LOCKED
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
