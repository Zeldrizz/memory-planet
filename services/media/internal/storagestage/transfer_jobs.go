package storagestage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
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
