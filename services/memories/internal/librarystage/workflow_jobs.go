package librarystage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shardstage"
)

// The legacy job owner can be absent. Recover it from the particular aggregate,
// never from the actor who submitted an upload for a shared memory.
const workflowJobsSource = ` FROM app.jobs j
LEFT JOIN app.privacy_intents p ON j.kind='PRIVACY_JOURNAL' AND j.aggregate_id=p.id
LEFT JOIN app.upload_sagas u ON j.kind='UPLOAD_SAGA' AND j.aggregate_id=u.id
LEFT JOIN app.attachment_actions r ON j.kind='ATTACHMENT_ACTION' AND j.aggregate_id=r.id AND r.kind='REPROCESS'
WHERE j.kind='PRIVACY_JOURNAL' OR u.id IS NOT NULL OR r.id IS NOT NULL`

func checkWorkflowJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
WITH workflow_jobs AS (
    SELECT j.*,coalesce(p.owner_id,u.owner_id,r.owner_id) AS bound_owner,
           r.fence->>'asset_generation' AS action_generation`+workflowJobsSource+`
)
SELECT EXISTS (
    SELECT FROM workflow_jobs j WHERE (
        j.bound_owner IS NULL
        OR j.aggregate_type<>CASE j.kind WHEN 'PRIVACY_JOURNAL' THEN 'privacy_intent'
             WHEN 'UPLOAD_SAGA' THEN 'upload_saga' ELSE 'attachment_action' END
        OR (j.owner_id IS NOT NULL AND j.owner_id<>j.bound_owner)
        OR (j.kind='ATTACHMENT_ACTION' AND j.aggregate_generation::text IS DISTINCT FROM j.action_generation)
        OR (j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count>=j.max_attempts)
        OR (j.state='RUNNING' AND (j.lease_token IS NULL OR j.lease_until IS NULL OR NOT EXISTS (
            SELECT FROM app.job_attempts a WHERE a.job_id=j.id AND a.attempt_no=j.attempt_count
              AND a.lease_token=j.lease_token AND a.finished_at IS NULL
        )))
    )
) OR EXISTS (
    SELECT FROM app.job_attempts a JOIN workflow_jobs j ON j.id=a.job_id
    WHERE a.finished_at IS NULL
      AND (j.state<>'RUNNING' OR a.lease_token IS DISTINCT FROM j.lease_token OR a.attempt_no<>j.attempt_count)
) OR EXISTS (
    SELECT FROM app.attachment_actions r JOIN app.attachment_slots s ON s.id=r.asset_id
    WHERE r.kind='REPROCESS' AND r.receipt IS NULL AND NOT s.terminal
      AND s.generation=r.next_generation AND s.state IN ('VERIFYING','PROCESSING')
      AND (SELECT count(*) FROM workflow_jobs j WHERE j.kind='ATTACHMENT_ACTION' AND j.aggregate_id=r.id
           AND j.state IN ('PENDING','RUNNING','RETRY_WAIT'))<>1
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot inspect historical Memories job ownership")
	}
	if invalid {
		return errors.New("historical Memories queue contains unbound or exhausted jobs")
	}
	return nil
}

func workflowJobs() shardstage.Projection {
	t := table("jobs", "id", `
		id owner_id kind aggregate_type aggregate_id aggregate_generation dedupe_key
		payload_version payload sensitive_payload_encrypted sensitive_payload_key_id
		state attempt_count max_attempts available_at lease_token lease_until heartbeat_at
		last_error_code created_at updated_at correlation_id`)
	return shardstage.Projection{Table: t, Source: `SELECT ` + shardstage.Destination("coalesce(p.owner_id,u.owner_id,r.owner_id)") + `,
		to_jsonb(j) || jsonb_build_object(
			'owner_id',coalesce(p.owner_id,u.owner_id,r.owner_id),'lease_token',NULL,'lease_until',NULL,'heartbeat_at',NULL,
			'state',CASE WHEN j.state='RUNNING' THEN 'RETRY_WAIT' ELSE j.state END
		)` + workflowJobsSource}
}

func workflowAttempts() shardstage.Projection {
	t := table("job_attempts", "id",
		"id job_id attempt_no lease_token worker_role started_at finished_at outcome error_code")
	return shardstage.Projection{Table: t, Source: `
		WITH jobs AS (
			SELECT j.id,j.updated_at,coalesce(p.owner_id,u.owner_id,r.owner_id) AS owner_id` + workflowJobsSource + `
		)
		SELECT ` + shardstage.Destination("j.owner_id") + `,
		to_jsonb(a) || CASE WHEN a.finished_at IS NULL THEN jsonb_build_object(
			'finished_at',greatest(j.updated_at,a.started_at),'outcome','RETRY_WAIT','error_code','migration_interrupted'
		) ELSE '{}'::jsonb END
		FROM app.job_attempts a JOIN jobs j ON j.id=a.job_id`}
}
