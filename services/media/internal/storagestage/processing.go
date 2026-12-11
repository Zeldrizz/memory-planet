package storagestage

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/shardstage"
)

// The replacement worker gets a new lease and new object keys. Unpublished
// allocations are collected first so an interrupted PUT cannot use the quota
// needed to finish the same job. A published or pinned object is never marked
// for cleanup by this transfer.
const abandonedVariants = `
WITH abandoned AS (
	SELECT b.id AS blob_id, a.id AS asset_id, j.id AS job_id, a.owner_id, a.generation, j.updated_at
	FROM app.physical_assets a JOIN app.jobs j ON j.aggregate_type='asset'
		AND j.aggregate_id=a.id AND j.aggregate_generation=a.generation
		AND j.kind IN (` + codecKinds + `) AND j.state IN ('PENDING','RUNNING','RETRY_WAIT')
		AND j.attempt_count<j.max_attempts
	JOIN app.blob_objects b ON b.asset_id=a.id AND b.purpose='VARIANT' AND b.state='RESERVED'
	WHERE a.state IN ('VERIFYING','PROCESSING')
	AND NOT EXISTS(SELECT FROM app.physical_variants v WHERE v.blob_id=b.id)
	AND NOT EXISTS(SELECT FROM app.blob_pins p WHERE p.blob_id=b.id)
)`

func checkProcessingJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, mediaWork+`
SELECT EXISTS (
	SELECT FROM app.physical_assets a
	WHERE a.state IN ('VERIFYING','PROCESSING') AND (
		(SELECT count(*) FROM app.jobs j
		 WHERE j.aggregate_type='asset' AND j.aggregate_id=a.id AND j.aggregate_generation=a.generation
		 AND j.kind IN (`+codecKinds+`) AND j.state IN ('PENDING','RUNNING','RETRY_WAIT')
		 AND j.attempt_count<j.max_attempts)<>1
	)
) OR EXISTS (
	SELECT FROM app.jobs j JOIN work m ON m.id=j.id
	WHERE (j.owner_id IS NOT NULL AND j.owner_id<>m.owner_id)
	OR (j.state='RUNNING' AND (j.attempt_count>=j.max_attempts OR j.lease_token IS NULL
	    OR j.lease_until IS NULL OR NOT EXISTS(SELECT FROM app.job_attempts a
	      WHERE a.job_id=j.id AND a.attempt_no=j.attempt_count AND a.lease_token=j.lease_token AND a.finished_at IS NULL)))
) OR EXISTS (
	SELECT FROM app.storage_writes w JOIN app.jobs j ON j.id=w.job_id JOIN work m ON m.id=j.id
	JOIN app.blob_objects b ON b.id=w.blob_id
	WHERE w.owner_id<>m.owner_id OR b.owner_id<>m.owner_id
	OR (j.aggregate_type='asset' AND (j.kind='ASSET_RESULT' OR b.asset_id IS DISTINCT FROM j.aggregate_id))
) OR EXISTS (
	SELECT FROM app.blob_objects b JOIN app.physical_assets a ON a.id=b.asset_id
	WHERE a.state IN ('VERIFYING','PROCESSING') AND b.purpose='VARIANT' AND b.state='RESERVED'
	AND (b.actual_bytes IS NOT NULL OR EXISTS(SELECT FROM app.physical_variants v WHERE v.blob_id=b.id)
	     OR EXISTS(SELECT FROM app.blob_pins p WHERE p.blob_id=b.id)
	     OR EXISTS(SELECT FROM runtime.recovery_pin_objects p WHERE p.blob_id=b.id)
	     OR NOT EXISTS(SELECT FROM app.jobs j JOIN work m ON m.id=j.id WHERE j.id=b.write_job_id
	        AND j.aggregate_type='asset' AND j.aggregate_id=a.id AND j.kind IN (`+codecKinds+`)
	        AND b.write_lease_token IS NOT NULL))
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot verify historical Media processing work")
	}
	if invalid {
		return errors.New("Media processing has conflicting jobs, variants or write receipts")
	}
	return nil
}

func blobs(epoch string) shardstage.Projection {
	p := owned("blob_objects", "id", `
		id owner_id purpose object_key state expected_bytes actual_bytes sha256 mime recovery_epoch retirement_id
		delete_claim deleted_at created_at accounted_bytes write_job_id write_lease_token asset_id archive_workflow_id health`)
	p.Source = abandonedVariants + `SELECT ` + shardstage.Destination("t.owner_id") + `,
		to_jsonb(t) ||
		CASE WHEN t.recovery_epoch=c.recovery_epoch THEN jsonb_build_object('recovery_epoch',$2::uuid) ELSE '{}'::jsonb END ||
		CASE WHEN a.job_id IS NOT NULL THEN jsonb_build_object('state','RETIRED','retirement_id',a.job_id)
		ELSE '{}'::jsonb END
		FROM app.blob_objects t CROSS JOIN app.runtime_control c LEFT JOIN abandoned a ON a.blob_id=t.id
		WHERE c.singleton`
	p.Parameters = []any{epoch}
	return p
}

func retirements(epoch string) shardstage.Projection {
	p := inEpoch(owned("variant_retirements", "id",
		"id asset_id owner_id generation manifest_id recovery_epoch created_at reason"), epoch)
	p.Source = abandonedVariants + p.Source + `
		UNION ALL SELECT DISTINCT ` + shardstage.Destination("a.owner_id") + `,jsonb_build_object(
		'id',a.job_id,'asset_id',a.asset_id,'owner_id',a.owner_id,'generation',a.generation,
		'manifest_id',NULL,'recovery_epoch',$2::uuid,'created_at',a.updated_at,'reason','INTERRUPTED_ATTEMPT')
		FROM abandoned a
		WHERE NOT EXISTS(SELECT FROM app.variant_retirements r WHERE r.id=a.job_id)`
	return p
}
