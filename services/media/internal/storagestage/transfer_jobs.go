package storagestage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

const transferWork = `j.kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE') AND (
	(j.aggregate_type='upload' AND u.archive_workflow_id IS NULL AND NOT (u.preparation ? 'import'))
	OR (j.aggregate_type='archive_upload' AND u.archive_workflow_id IS NOT NULL)
)`

func checkTransferJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.upload_commands r JOIN app.upload_sessions u ON u.id=r.upload_id
    WHERE r.owner_id<>u.owner_id
) OR EXISTS (
    SELECT FROM app.archive_writes aw JOIN app.archive_workflows w ON w.id=aw.workflow_id
    JOIN app.blob_objects b ON b.id=aw.blob_id
    WHERE aw.owner_id<>w.owner_id OR b.owner_id<>w.owner_id OR b.archive_workflow_id IS DISTINCT FROM w.id
    OR b.purpose<>'EXPORT' OR aw.generation>w.generation
) OR EXISTS (
    SELECT FROM app.import_file_writes f JOIN app.upload_sessions u ON u.id=f.upload_id
    JOIN app.archive_workflows w ON w.id=f.workflow_id
    WHERE f.owner_id<>w.owner_id OR f.owner_id<>u.owner_id OR f.blob_id<>u.blob_id
       OR f.generation>w.generation OR u.preparation#>>'{import,id}' IS DISTINCT FROM w.id::text
) OR EXISTS (
    SELECT FROM app.upload_sessions u LEFT JOIN app.physical_assets a ON a.id=u.asset_id
    LEFT JOIN app.archive_workflows w ON w.id=u.archive_workflow_id
    WHERE (u.archive_workflow_id IS NULL AND NOT (u.preparation ? 'import') AND a.state='AWAITING_UPLOAD'
       OR w.kind='IMPORT' AND w.state='ACTIVE')
    AND u.state IN ('INITIALIZING','FINALIZING')
    AND (
        (u.state='FINALIZING' AND (u.storage_id IS NULL OR u.finalize_manifest_hash IS NULL))
        OR (SELECT count(*) FROM app.jobs j
            WHERE j.kind=CASE WHEN u.state='INITIALIZING' THEN 'UPLOAD_INIT' ELSE 'UPLOAD_COMPLETE' END
            AND j.aggregate_type=CASE WHEN u.archive_workflow_id IS NULL THEN 'upload' ELSE 'archive_upload' END
            AND j.aggregate_id=u.id AND j.aggregate_generation=u.generation
            AND (j.owner_id=u.owner_id OR j.owner_id IS NULL)
            AND j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count<j.max_attempts)<>1
    )
) OR EXISTS (
    SELECT FROM app.jobs j JOIN app.upload_sessions u ON u.id=j.aggregate_id
    WHERE `+transferWork+` AND (
        (j.owner_id IS NOT NULL AND j.owner_id<>u.owner_id)
        OR (j.state='RUNNING' AND (j.lease_token IS NULL OR j.lease_until IS NULL OR NOT EXISTS (
            SELECT FROM app.job_attempts a WHERE a.job_id=j.id AND a.attempt_no=j.attempt_count
            AND a.lease_token=j.lease_token AND a.finished_at IS NULL
        )))
    )
) OR EXISTS (
    SELECT FROM app.storage_writes w
    JOIN app.jobs j ON j.id=w.job_id JOIN app.upload_sessions u ON u.id=j.aggregate_id
    WHERE `+transferWork+` AND (w.owner_id<>u.owner_id OR w.blob_id<>u.blob_id)
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot verify historical Media transfer jobs")
	}
	if invalid {
		return errors.New("Media transfer has a conflicting job, lease or write receipt")
	}
	return nil
}
