package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// ReconcileRestoreTransfers is a disaster-restore step, never migration cutover.
// Old multipart IDs and worker leases cannot address the new isolated bucket.
// Verified originals stay charged and may be retried after logical reconciliation.
// Archives' unassigned item budgets remain explicit until its own restore step.
func ReconcileRestoreTransfers(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	if err := PlanRestoreObjects(ctx, tx, target); err != nil {
		return err
	}
	var copied, reconciled bool
	if err := tx.QueryRow(ctx, `SELECT verified_at IS NOT NULL,transfers_reconciled_at IS NOT NULL
 FROM app.restore_storage WHERE restore_id=$1`, target.RestoreID).Scan(&copied, &reconciled); err != nil {
		return err
	}
	if !copied {
		return errors.New("verified destination required before transfer reconciliation")
	}
	if err := verifyKnownRestoreJobs(ctx, tx); err != nil {
		return err
	}
	if reconciled {
		return nil
	}
	// An intact descriptor cannot refer to an absent or mismatched current
	// rendition. Do not silently turn a missing READY file into success.
	var invalid bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.physical_assets a JOIN app.blob_objects b ON b.id=a.original_blob_id WHERE a.owner_id<>b.owner_id)
 OR EXISTS(SELECT 1 FROM app.upload_sessions u JOIN app.blob_objects b ON b.id=u.blob_id WHERE u.owner_id<>b.owner_id)
 OR EXISTS(SELECT 1 FROM app.physical_assets a
 WHERE a.state='READY' AND (a.manifest_id IS NULL OR NOT EXISTS(
  SELECT 1 FROM app.physical_variants v WHERE v.asset_id=a.id AND v.manifest_id=a.manifest_id)
 OR EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.blob_objects b ON b.id=v.blob_id
  LEFT JOIN app.restore_objects r ON r.blob_id=b.id AND r.restore_id=$1
  WHERE v.asset_id=a.id AND v.manifest_id=a.manifest_id AND
  (r.verified_at IS NULL OR b.state<>'AVAILABLE' OR b.owner_id<>a.owner_id OR
   b.actual_bytes<>v.bytes OR b.sha256<>v.sha256))))`, target.RestoreID).
		Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("restored READY descriptor lacks verified bytes")
	}
	statements := []string{
		`INSERT INTO app.restore_transfer_sources(restore_id,asset_id,owner_id,memory_id,upload_id,state)
 SELECT current_setting('memoryplanet.restore_id')::uuid,id,owner_id,memory_id,upload_id,state FROM app.physical_assets`,
		// Withheld/unverified allocations are absent in this target; no DELETE is
		// issued to the source bucket. Their audit identity and delete claim remain.
		`UPDATE app.blob_objects b SET state='DELETED',accounted_bytes=0,
  delete_claim=coalesce(delete_claim,gen_random_uuid()),deleted_at=coalesce(deleted_at,now()),
  object_key='restore/'||current_setting('memoryplanet.restore_id')::uuid::text||'/withheld/'||b.id::text,
  recovery_epoch=(SELECT restore_epoch FROM runtime.recovery_barrier WHERE singleton),
  write_job_id=NULL,write_lease_token=NULL
  WHERE NOT EXISTS(SELECT 1 FROM app.restore_objects r WHERE r.restore_id=current_setting('memoryplanet.restore_id')::uuid AND r.blob_id=b.id AND r.verified_at IS NOT NULL)`,
		`UPDATE app.blob_objects b SET accounted_bytes=CASE WHEN purpose IN ('ORIGINAL','VARIANT') THEN actual_bytes ELSE 0 END,
  write_job_id=NULL,write_lease_token=NULL WHERE EXISTS(
  SELECT 1 FROM app.restore_objects r WHERE r.restore_id=current_setting('memoryplanet.restore_id')::uuid AND r.blob_id=b.id AND r.verified_at IS NOT NULL)`,
		`UPDATE app.physical_assets a SET
  state=CASE WHEN a.state IN ('PURGING','PURGED','CANCELLED','READY') THEN a.state
   WHEN b.state='AVAILABLE' AND b.health='HEALTHY' THEN 'FAILED' ELSE 'CANCELLED' END,
  generation=generation+CASE WHEN a.state IN ('AWAITING_UPLOAD','VERIFYING','PROCESSING','FAILED') THEN 1 ELSE 0 END,
  failure_code=CASE WHEN a.state IN ('AWAITING_UPLOAD','VERIFYING','PROCESSING','FAILED') THEN 'processing_interrupted' ELSE failure_code END,
  original_available=b.state='AVAILABLE' AND b.health='HEALTHY' AND a.state NOT IN ('PURGING','PURGED','CANCELLED'),
  recovery_epoch=(SELECT restore_epoch FROM runtime.recovery_barrier WHERE singleton),
  revision=revision+1,updated_at=now()
  FROM app.blob_objects b WHERE b.id=a.original_blob_id AND b.owner_id=a.owner_id`,
		`UPDATE app.upload_sessions u SET state=CASE WHEN b.state='AVAILABLE' AND b.health='HEALTHY'
   AND NOT EXISTS(SELECT 1 FROM app.physical_assets a WHERE a.id=u.asset_id AND a.state IN ('PURGING','PURGED','CANCELLED'))
   THEN 'STORED' ELSE 'ABORTED' END,
  storage_id=NULL,generation=generation+1,reservation_settled=true,preparation='{}',updated_at=now()
  FROM app.blob_objects b WHERE b.id=u.blob_id AND b.owner_id=u.owner_id`,
		`DELETE FROM app.upload_parts`,
		// Reconstruct from the verified physical ledger, not repeated subtraction of
		// pre-crash reservations. Imported unassigned capacity is a separate ledger.
		`UPDATE app.storage_accounts q SET
  committed_bytes=(SELECT coalesce(sum(accounted_bytes),0) FROM app.blob_objects b WHERE b.owner_id=q.owner_id),
  reserved_bytes=(SELECT coalesce(sum(remaining_bytes),0) FROM app.import_item_budgets b WHERE b.owner_id=q.owner_id AND NOT closed),
  version=version+1,updated_at=now()`,
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,heartbeat_at=NULL,
  last_error_code='processing_interrupted',updated_at=now() WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')`,
		`UPDATE app.job_attempts SET finished_at=coalesce(finished_at,now()),outcome='CANCELLED',error_code='processing_interrupted' WHERE finished_at IS NULL`,
		`UPDATE app.storage_writes SET state='SETTLED',finished_at=coalesce(finished_at,now()) WHERE state<>'SETTLED'`,
		`UPDATE app.archive_writes SET state='SETTLED' WHERE state<>'SETTLED'`,
		`UPDATE app.import_file_writes SET state='SETTLED' WHERE state<>'SETTLED'`,
		`UPDATE app.attachment_actions SET state='OBSOLETE' WHERE state='ACCEPTED'`,
		`UPDATE app.runtime_control SET restore_required=true,
  recovery_epoch=(SELECT restore_epoch FROM runtime.recovery_barrier WHERE singleton),updated_at=now() WHERE singleton`,
		`UPDATE app.restore_storage SET transfers_reconciled_at=now() WHERE restore_id=current_setting('memoryplanet.restore_id')::uuid`,
	}
	for _, statement := range statements {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
