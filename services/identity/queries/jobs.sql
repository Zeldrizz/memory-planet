-- name: LockRuntimeForWork :one
SELECT restore_required FROM app.runtime_control WHERE singleton FOR SHARE;

-- name: ExpireExhaustedJobs :exec
UPDATE app.jobs SET state='FAILED',last_error_code='lease_expired',updated_at=now()
WHERE state='RUNNING' AND lease_until<now() AND attempt_count>=max_attempts AND kind=ANY(sqlc.arg(kinds)::text[]);

-- name: ClaimJob :one
WITH candidate AS (
 SELECT id FROM app.jobs WHERE (kind<>'MAIL' OR EXISTS(SELECT 1 FROM app.users u WHERE u.id=app.jobs.owner_id AND u.state IN('ACTIVE','PENDING_VERIFICATION') AND u.blocked_at IS NULL AND u.provisioned_at IS NOT NULL)) AND kind=ANY(sqlc.arg(kinds)::text[]) AND attempt_count<max_attempts AND
 ((state IN ('PENDING','RETRY_WAIT') AND available_at<=now()) OR (state='RUNNING' AND lease_until<now()))
 ORDER BY available_at,id FOR UPDATE SKIP LOCKED LIMIT 1)
UPDATE app.jobs j SET state='RUNNING',attempt_count=attempt_count+1,lease_token= sqlc.arg(token)::uuid,
 lease_until=clock_timestamp()+interval '90 seconds',heartbeat_at=clock_timestamp(),updated_at=now()
FROM candidate c WHERE j.id=c.id
RETURNING j.correlation_id::text AS correlation_id,j.id::text AS id,coalesce(j.owner_id::text,'')::text AS owner_id,j.kind,j.aggregate_type,j.aggregate_id::text AS aggregate_id,
 j.aggregate_generation,j.payload,j.sensitive_payload_encrypted,coalesce(j.sensitive_payload_key_id,'') AS sensitive_key_id,
 j.lease_token::text AS lease_token,j.attempt_count,j.max_attempts;

-- name: InsertJobAttempt :exec
INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role) VALUES(sqlc.arg(job_id)::uuid,sqlc.arg(attempt),sqlc.arg(token)::uuid,sqlc.arg(role));

-- name: HeartbeatJob :execrows
UPDATE app.jobs SET heartbeat_at=clock_timestamp(),lease_until=clock_timestamp()+interval '90 seconds'
WHERE id= sqlc.arg(id)::uuid AND lease_token= sqlc.arg(token)::uuid AND aggregate_generation= sqlc.arg(generation) AND state='RUNNING' AND lease_until>clock_timestamp();

-- name: FinishJob :execrows
UPDATE app.jobs SET state= sqlc.arg(state),lease_until=NULL,sensitive_payload_encrypted=NULL,sensitive_payload_key_id=NULL,updated_at=now()
WHERE id= sqlc.arg(id)::uuid AND lease_token= sqlc.arg(token)::uuid AND aggregate_generation= sqlc.arg(generation) AND state='RUNNING' AND lease_until>clock_timestamp();

-- name: FinishJobAttempt :exec
UPDATE app.job_attempts SET finished_at=now(),outcome= sqlc.arg(state) WHERE job_id= sqlc.arg(id)::uuid AND lease_token= sqlc.arg(token)::uuid;

-- name: FailJob :execrows
UPDATE app.jobs SET state=CASE WHEN sqlc.arg(permanent)::boolean OR attempt_count>=max_attempts THEN 'FAILED' ELSE 'RETRY_WAIT' END,
 lease_until=NULL,available_at=now() + sqlc.arg(delay_seconds)::double precision*interval '1 second',last_error_code= sqlc.arg(error_code),updated_at=now()
WHERE id= sqlc.arg(id)::uuid AND lease_token= sqlc.arg(token)::uuid AND aggregate_generation= sqlc.arg(generation) AND state='RUNNING' AND lease_until>clock_timestamp();

-- name: FailJobAttempt :exec
UPDATE app.job_attempts SET finished_at=now(),outcome='FAILED',error_code= sqlc.arg(error_code) WHERE job_id= sqlc.arg(id)::uuid AND lease_token= sqlc.arg(token)::uuid;
