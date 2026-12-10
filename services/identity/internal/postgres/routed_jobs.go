package postgres

import (
	"context"
	"errors"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

var jobErrorCode = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// A fixed slot per kind combination keeps independent mail/privacy/quota
// workers from repeatedly skipping the same part of the virtual bucket map.
func jobKindSlot(kinds []string) (int, error) {
	if len(kinds) < 1 || len(kinds) > 5 {
		return 0, fault.New("invalid_request")
	}
	slot := 0
	for _, kind := range kinds {
		switch kind {
		case "MAIL":
			slot |= 1
		case "PRIVACY_JOURNAL":
			slot |= 2
		case "ADMIN_QUOTA":
			slot |= 4
		case "ADMIN_ACCOUNT":
			slot |= 8
		case "OPERATOR_ROLE":
			slot |= 16
		default:
			return 0, fault.New("invalid_request")
		}
	}
	return slot, nil
}

const eligibleMailJob = `(j.kind<>'MAIL' OR EXISTS(SELECT 1 FROM app.users u WHERE u.id=j.owner_id
 AND u.generation=j.aggregate_generation AND u.state IN('ACTIVE','PENDING_VERIFICATION')
 AND u.blocked_at IS NULL AND u.provisioned_at IS NOT NULL))`

// Provisioning and registration finish on different primaries. A provisioned
// owner alone does not mean that its email is usable for login yet. Confirm
// the authoritative login directory after closing the owner's SQL transaction.
func (s *RoutedRepository) mailLoginReady(ctx context.Context, owner string) (bool, error) {
	var email string
	if err := s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		return store.Pool.QueryRow(ctx, `SELECT email_normalized FROM app.users WHERE id=$1`, owner).Scan(&email)
	}); err != nil {
		return false, err
	}
	actual, err := s.resolve(ctx, "email", email)
	if fault.Code(err) == "resource_not_found" {
		return false, nil
	}
	return actual == owner && err == nil, err
}

// Deferring a not-yet-visible registration must not consume a delivery
// attempt or keep an older job ahead of ready mail in the same bucket window.
func (s *RoutedRepository) deferMail(ctx context.Context, owner, id string) error {
	return s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		_, err := store.Pool.Exec(ctx, `UPDATE app.jobs
 SET available_at=clock_timestamp()+interval '1 second'
 WHERE id=$1 AND owner_id=$2 AND kind='MAIL' AND attempt_count<max_attempts
 AND (state IN('PENDING','RETRY_WAIT') OR (state='RUNNING' AND lease_until<now()))`, id, owner)
		return err
	})
}

func (s *RoutedRepository) Claim(ctx context.Context, kinds []string, role string) (*jobs.Job, error) {
	ctx, cancelClaim := context.WithTimeout(ctx, 2*time.Second)
	defer cancelClaim()
	slot, err := jobKindSlot(kinds)
	if err != nil {
		return nil, err
	}
	if role == "" || len(role) > 128 {
		return nil, fault.New("invalid_request")
	}
	window := s.queueWindows[(s.jobCursors[slot].Add(1)-1)%uint64(len(s.queueWindows))]
	var id, owner, kind string
	var exhausted bool
	lead, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	err = s.router.WithShard(lead, window.ShardID, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT head.id::text,head.owner_id::text,head.kind,head.exhausted
   FROM runtime.current_buckets('identity',$1,$2,$3,$4) AS active
   CROSS JOIN LATERAL (
    SELECT j.id,j.owner_id,j.kind,j.available_at,j.attempt_count>=j.max_attempts AS exhausted FROM app.jobs j
    WHERE j.owner_bucket=active.bucket AND j.kind=ANY($5::text[]) AND
     ((j.state IN('PENDING','RETRY_WAIT') AND j.attempt_count<j.max_attempts AND j.available_at<=now() AND `+eligibleMailJob+`)
      OR (j.state='RUNNING' AND j.lease_until<now() AND j.available_at<=now()))
    ORDER BY j.available_at,j.id LIMIT 1
   ) AS head ORDER BY head.available_at,head.id LIMIT 1`, window.ShardID, s.router.Catalog().Epoch(), window.Buckets, window.Generations, kinds).Scan(&id, &owner, &kind, &exhausted)
	})
	cancel()
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, routingError(err)
	}
	if kind == "MAIL" && !exhausted {
		// Leave part of the existing claim deadline for postponement if the
		// login primary is unavailable. A failed directory must not monopolize
		// this window's oldest candidate or consume a delivery attempt.
		read, stop := context.WithTimeout(ctx, time.Second)
		ready, err := s.mailLoginReady(read, owner)
		stop()
		if err != nil {
			return nil, errors.Join(err, s.deferMail(ctx, owner, id))
		}
		if !ready {
			return nil, s.deferMail(ctx, owner, id)
		}
	}
	var out *jobs.Job
	err = s.owned(ctx, owner, func(ctx context.Context, store *Store) error {
		return store.InTx(ctx, func(tx pgx.Tx) error {
			// Persist terminal exhaustion even when this claim returns no new work.
			var expiredLease string
			err := tx.QueryRow(ctx, `WITH expired AS (
    SELECT id,lease_token FROM app.jobs WHERE id=$1 AND owner_id=$2 AND kind=ANY($3::text[])
     AND state='RUNNING' AND lease_until<now() AND attempt_count>=max_attempts
     FOR UPDATE SKIP LOCKED
   ) UPDATE app.jobs j SET state='FAILED',last_error_code='lease_expired',
     lease_token=NULL,lease_until=NULL,updated_at=now()
   FROM expired e WHERE j.id=e.id RETURNING e.lease_token::text`, id, owner, kinds).Scan(&expiredLease)
			if err == nil {
				if expiredLease != "" {
					_, err = tx.Exec(ctx, `UPDATE app.job_attempts SET finished_at=now(),outcome='FAILED',error_code='lease_expired'
      WHERE job_id=$1 AND lease_token=$2 AND finished_at IS NULL`, id, expiredLease)
				}
				return err
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			job := jobs.Job{LeaseToken: uuid.NewString()}
			err = tx.QueryRow(ctx, `WITH candidate AS (
    SELECT j.id FROM app.jobs j WHERE j.id=$1 AND j.owner_id=$2 AND j.kind=ANY($3::text[])
     AND j.attempt_count<j.max_attempts AND `+eligibleMailJob+` AND
     ((j.state IN('PENDING','RETRY_WAIT') AND j.available_at<=now()) OR (j.state='RUNNING' AND j.lease_until<now() AND j.available_at<=now()))
     FOR UPDATE SKIP LOCKED
   ) UPDATE app.jobs j SET state='RUNNING',attempt_count=attempt_count+1,lease_token=$4,
     lease_until=clock_timestamp()+interval '90 seconds',heartbeat_at=clock_timestamp(),updated_at=now()
   FROM candidate c WHERE j.id=c.id
   RETURNING j.correlation_id::text,j.id::text,j.owner_id::text,j.kind,j.aggregate_type,j.aggregate_id::text,
     j.aggregate_generation,j.payload,j.sensitive_payload_encrypted,coalesce(j.sensitive_payload_key_id,''),
     j.attempt_count,j.max_attempts`, id, owner, kinds, job.LeaseToken).
				Scan(&job.CorrelationID, &job.ID, &job.OwnerID, &job.Kind, &job.AggregateType, &job.AggregateID, &job.Generation,
					&job.Payload, &job.SensitivePayload, &job.SensitiveKeyID, &job.Attempt, &job.MaxAttempts)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role) VALUES($1,$2,$3,$4)`, job.ID, job.Attempt, job.LeaseToken, role); err != nil {
				return err
			}
			out = &job
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// A lease token alone is insufficient: the actual row must belong to this
// owner, job kind and aggregate even when another account shares the database.
func (s *RoutedRepository) withJob(ctx context.Context, job jobs.Job, fn func(context.Context, *Store) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.owned(ctx, job.OwnerID, func(ctx context.Context, store *Store) error {
		var ready bool
		if err := store.Pool.QueryRow(ctx, `SELECT coalesce(NOT restore_required AND recovery_epoch=$1,false)
   FROM app.runtime_control WHERE singleton FOR SHARE`, store.Epoch).Scan(&ready); err != nil {
			return err
		}
		if !ready {
			return fault.New("dependency_unavailable")
		}
		var valid bool
		err := store.Pool.QueryRow(ctx, `SELECT kind=$3 AND aggregate_id=$4 AND aggregate_generation=$5 AND aggregate_type=$7
    AND lease_token=$6 AND state='RUNNING' AND lease_until>clock_timestamp()
    FROM app.jobs WHERE id=$1 AND owner_id=$2 FOR UPDATE`, job.ID, job.OwnerID, job.Kind, job.AggregateID, job.Generation, job.LeaseToken, job.AggregateType).Scan(&valid)
		if err != nil {
			return err
		}
		if !valid {
			return fault.New("state_conflict")
		}
		return fn(ctx, store)
	})
}

func (s *RoutedRepository) Heartbeat(ctx context.Context, job jobs.Job) (bool, error) {
	alive := false
	err := s.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		alive, err = store.Heartbeat(ctx, job)
		return err
	})
	if fault.Code(err) == "state_conflict" {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return alive, nil
}

func (s *RoutedRepository) Finish(ctx context.Context, job jobs.Job, state string) error {
	if state != "SUCCEEDED" && state != "CANCELLED" {
		return fault.New("invalid_request")
	}
	return s.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		return store.Finish(ctx, job, state)
	})
}

func (s *RoutedRepository) Fail(ctx context.Context, job jobs.Job, code string, permanent bool, delay time.Duration) error {
	if !jobErrorCode.MatchString(code) || delay < 0 || delay > time.Hour {
		return fault.New("invalid_request")
	}
	return s.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		return store.Fail(ctx, job, code, permanent, delay)
	})
}

func (s *RoutedRepository) JournalEnvelope(ctx context.Context, job jobs.Job) ([]byte, error) {
	if job.Kind != "PRIVACY_JOURNAL" || job.AggregateType != "privacy_intent" {
		return nil, fault.New("invalid_request")
	}
	var out []byte
	err := s.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		var err error
		out, err = store.JournalEnvelope(ctx, job)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *RoutedRepository) AcknowledgePrivacy(ctx context.Context, job jobs.Job, receipt privacy.Receipt) error {
	return s.withJob(ctx, job, func(ctx context.Context, store *Store) error {
		return store.AcknowledgePrivacy(ctx, job, receipt)
	})
}

var _ jobs.Repository = (*RoutedRepository)(nil)
