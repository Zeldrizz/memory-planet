package storagestage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shardstage"
)

const ordinaryTransfer = `j.kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE') AND j.aggregate_type='upload'
    AND u.archive_workflow_id IS NULL AND NOT (u.preparation ? 'import')`

func checkTransferJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.upload_commands r JOIN app.upload_sessions u ON u.id=r.upload_id
    WHERE r.owner_id<>u.owner_id
) OR EXISTS (
    SELECT FROM app.upload_sessions u JOIN app.physical_assets a ON a.id=u.asset_id
    WHERE u.archive_workflow_id IS NULL AND NOT (u.preparation ? 'import')
    AND u.state IN ('INITIALIZING','FINALIZING') AND a.state='AWAITING_UPLOAD'
    AND (
        (u.state='FINALIZING' AND (u.storage_id IS NULL OR u.finalize_manifest_hash IS NULL))
        OR (SELECT count(*) FROM app.jobs j
            WHERE j.kind=CASE WHEN u.state='INITIALIZING' THEN 'UPLOAD_INIT' ELSE 'UPLOAD_COMPLETE' END
            AND j.aggregate_type='upload' AND j.aggregate_id=u.id AND j.aggregate_generation=u.generation
            AND (j.owner_id=u.owner_id OR j.owner_id IS NULL)
            AND j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count<j.max_attempts)<>1
    )
) OR EXISTS (
    SELECT FROM app.jobs j JOIN app.upload_sessions u ON u.id=j.aggregate_id
    WHERE `+ordinaryTransfer+` AND (
        (j.owner_id IS NOT NULL AND j.owner_id<>u.owner_id)
        OR (j.state='RUNNING' AND (j.lease_token IS NULL OR j.lease_until IS NULL OR NOT EXISTS (
            SELECT FROM app.job_attempts a WHERE a.job_id=j.id AND a.attempt_no=j.attempt_count
            AND a.lease_token=j.lease_token AND a.finished_at IS NULL
        )))
    )
) OR EXISTS (
    SELECT FROM app.storage_writes w
    JOIN app.jobs j ON j.id=w.job_id JOIN app.upload_sessions u ON u.id=j.aggregate_id
    WHERE `+ordinaryTransfer+` AND (w.owner_id<>u.owner_id OR w.blob_id<>u.blob_id)
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot verify historical Media transfer jobs")
	}
	if invalid {
		return errors.New("Media transfer has a conflicting job, lease or write receipt")
	}
	return nil
}

func transferJobs() shardstage.Projection {
	p := project("jobs", "id", `
		id owner_id kind aggregate_type aggregate_id aggregate_generation dedupe_key
		payload_version payload sensitive_payload_encrypted sensitive_payload_key_id
		state attempt_count max_attempts available_at lease_token lease_until heartbeat_at
		last_error_code created_at updated_at correlation_id repair_completed_at`, "u.owner_id", "")
	p.Source = `SELECT ` + shardstage.Destination("u.owner_id") + `, to_jsonb(j) || jsonb_build_object(
		'owner_id',u.owner_id,'lease_token',NULL,'lease_until',NULL,'heartbeat_at',NULL,
		'state',CASE WHEN j.state='RUNNING' THEN 'RETRY_WAIT' ELSE j.state END,
		'available_at',greatest(j.available_at,(SELECT max(w.not_before) FROM app.storage_writes w
			WHERE w.blob_id=u.blob_id AND w.state<>'SETTLED'))
	)
	FROM app.jobs j JOIN app.upload_sessions u ON u.id=j.aggregate_id WHERE ` + ordinaryTransfer
	return p
}

func transferAttempts() shardstage.Projection {
	p := project("job_attempts", "id",
		"id job_id attempt_no lease_token worker_role started_at finished_at outcome error_code", "u.owner_id", "")
	p.Source = `SELECT ` + shardstage.Destination("u.owner_id") + `,
		to_jsonb(a) || CASE WHEN a.finished_at IS NULL THEN jsonb_build_object(
			'finished_at',greatest(j.updated_at,a.started_at),'outcome','RETRY_WAIT','error_code','migration_interrupted')
		ELSE '{}'::jsonb END
		FROM app.job_attempts a JOIN app.jobs j ON j.id=a.job_id JOIN app.upload_sessions u ON u.id=j.aggregate_id
		WHERE ` + ordinaryTransfer
	return p
}

func transferWrites() shardstage.Projection {
	p := project("storage_writes", "id",
		"id owner_id blob_id job_id lease_token recovery_epoch state not_before created_at finished_at", "u.owner_id", "")
	p.Source = `SELECT ` + shardstage.Destination("u.owner_id") + `,
		to_jsonb(w) || CASE WHEN w.state='IN_FLIGHT' THEN jsonb_build_object(
			'state','UNCERTAIN','finished_at',greatest(w.created_at,j.updated_at))
		ELSE '{}'::jsonb END
		FROM app.storage_writes w JOIN app.jobs j ON j.id=w.job_id JOIN app.upload_sessions u ON u.id=j.aggregate_id
		WHERE ` + ordinaryTransfer
	return p
}
