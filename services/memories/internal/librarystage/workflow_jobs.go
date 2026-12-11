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
LEFT JOIN app.upload_sagas u ON j.kind='UPLOAD_SAGA' AND j.aggregate_id=u.id AND NOT (u.preparation ? 'import')
WHERE j.kind='PRIVACY_JOURNAL' OR u.id IS NOT NULL`

func checkWorkflowJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.jobs j
    LEFT JOIN app.privacy_intents p ON j.kind='PRIVACY_JOURNAL' AND j.aggregate_id=p.id
    LEFT JOIN app.upload_sagas u ON j.kind='UPLOAD_SAGA' AND j.aggregate_id=u.id AND NOT (u.preparation ? 'import')
    WHERE (j.kind='PRIVACY_JOURNAL' OR u.id IS NOT NULL) AND (
        coalesce(p.owner_id,u.owner_id) IS NULL
        OR j.aggregate_type<>CASE WHEN j.kind='PRIVACY_JOURNAL' THEN 'privacy_intent' ELSE 'upload_saga' END
        OR (j.owner_id IS NOT NULL AND j.owner_id<>coalesce(p.owner_id,u.owner_id))
        OR (j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count>=j.max_attempts)
        OR (j.state='RUNNING' AND (j.lease_token IS NULL OR j.lease_until IS NULL OR NOT EXISTS (
            SELECT FROM app.job_attempts a WHERE a.job_id=j.id AND a.attempt_no=j.attempt_count
              AND a.lease_token=j.lease_token AND a.finished_at IS NULL
        )))
    )
) OR EXISTS (
    SELECT FROM app.job_attempts a JOIN app.jobs j ON j.id=a.job_id
    WHERE a.finished_at IS NULL
      AND (j.kind='PRIVACY_JOURNAL' OR (j.kind='UPLOAD_SAGA' AND EXISTS (
          SELECT FROM app.upload_sagas u WHERE u.id=j.aggregate_id AND NOT (u.preparation ? 'import')
      )))
      AND (j.state<>'RUNNING' OR a.lease_token IS DISTINCT FROM j.lease_token OR a.attempt_no<>j.attempt_count)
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
	return shardstage.Projection{Table: t, Source: `SELECT ` + shardstage.Destination("coalesce(p.owner_id,u.owner_id)") + `,
		to_jsonb(j) || jsonb_build_object(
			'owner_id',coalesce(p.owner_id,u.owner_id),'lease_token',NULL,'lease_until',NULL,'heartbeat_at',NULL,
			'state',CASE WHEN j.state='RUNNING' THEN 'RETRY_WAIT' ELSE j.state END
		)` + workflowJobsSource}
}

func workflowAttempts() shardstage.Projection {
	t := table("job_attempts", "id",
		"id job_id attempt_no lease_token worker_role started_at finished_at outcome error_code")
	return shardstage.Projection{Table: t, Source: `
		WITH jobs AS (
			SELECT j.id,j.updated_at,coalesce(p.owner_id,u.owner_id) AS owner_id` + workflowJobsSource + `
		)
		SELECT ` + shardstage.Destination("j.owner_id") + `,
		to_jsonb(a) || CASE WHEN a.finished_at IS NULL THEN jsonb_build_object(
			'finished_at',greatest(j.updated_at,a.started_at),'outcome','RETRY_WAIT','error_code','migration_interrupted'
		) ELSE '{}'::jsonb END
		FROM app.job_attempts a JOIN jobs j ON j.id=a.job_id`}
}
