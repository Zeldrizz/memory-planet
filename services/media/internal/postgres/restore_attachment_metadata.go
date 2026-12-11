package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restoreattachments"
)

func verifyRestoreAttachmentMetadata(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	if err := restoreattachments.VerifyPurges(ctx, tx, stamp); err != nil {
		return err
	}
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.restore_storage WHERE singleton
 AND restore_id=$1 AND journal_digest=$3 AND transfers_reconciled_at IS NOT NULL)
 OR EXISTS(SELECT 1 FROM app.physical_assets a LEFT JOIN `+restoreattachments.CurrentRows+` r ON r.asset_id=a.id AND r.restore_id=$1
 WHERE r.asset_id IS NULL OR
 jsonb_build_object('asset_id',a.id,'owner_id',a.owner_id,'memory_id',a.memory_id,
 'upload_id',a.upload_id,'asset_generation',a.generation,'owner_generation',a.owner_generation,
 'memory_generation',a.memory_generation,'recovery_epoch',a.recovery_epoch)
 IS DISTINCT FROM r.response->'result'->'fence' OR a.recovery_epoch<>$2 OR
 a.state IS DISTINCT FROM r.response->'result'->>'state' OR
 a.revision IS DISTINCT FROM (r.response->'result'->>'revision')::bigint OR
 (a.original_available AND NOT EXISTS(SELECT 1 FROM app.blob_objects b JOIN app.restore_objects o ON o.blob_id=b.id AND o.restore_id=$1
 WHERE b.id=a.original_blob_id AND b.owner_id=a.owner_id AND b.recovery_epoch=$2 AND b.state='AVAILABLE' AND b.health='HEALTHY'
 AND o.verified_at IS NOT NULL AND o.target_key=b.object_key AND o.bytes=b.actual_bytes AND o.sha256=b.sha256)) OR
 a.original_available IS DISTINCT FROM (r.response->'result'->'descriptor'->>'original_available')::boolean OR
 coalesce(a.failure_code,'') IS DISTINCT FROM coalesce(r.response->'result'->>'failure_code','') OR
 (a.state IN ('READY','FAILED') AND (
 NOT EXISTS(SELECT 1 FROM app.storage_accounts q WHERE q.owner_id=a.owner_id AND NOT q.tombstoned AND q.generation=a.owner_generation) OR
 coalesce(a.manifest_id::text,'') IS DISTINCT FROM r.response->'result'->'descriptor'->>'manifest_id' OR
 a.source_quality IS DISTINCT FROM r.response->'result'->'descriptor'->>'source_quality' OR
 a.original_available IS DISTINCT FROM (r.response->'result'->'descriptor'->>'retryable')::boolean OR
 (SELECT coalesce(jsonb_agg(jsonb_build_object('id',v.id,'blob_id',v.blob_id,'sha256',v.sha256,
 'role',v.role,'mime',v.mime,'bytes',v.bytes,'width',v.width,'height',v.height,'metadata_sanitized',v.metadata_sanitized) ORDER BY v.role,v.id),'[]'::jsonb)
 FROM app.physical_variants v WHERE v.asset_id=a.id AND v.manifest_id=a.manifest_id)
 IS DISTINCT FROM r.response->'result'->'descriptor'->'variants' OR
 EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.blob_objects b ON b.id=v.blob_id
 WHERE v.asset_id=a.id AND v.manifest_id=a.manifest_id AND
 (v.generation<>a.generation OR b.owner_id<>a.owner_id OR b.recovery_epoch<>$2 OR
 b.state<>'AVAILABLE' OR b.health<>'HEALTHY' OR b.sha256 IS DISTINCT FROM v.sha256 OR b.actual_bytes IS DISTINCT FROM v.bytes))
 )))
 OR EXISTS(SELECT 1 FROM app.physical_assets a WHERE a.state='PURGED' AND EXISTS(
 SELECT 1 FROM app.blob_objects b WHERE (b.asset_id=a.id OR b.id=a.original_blob_id OR EXISTS(SELECT 1 FROM app.physical_variants v WHERE v.asset_id=a.id AND v.blob_id=b.id)) AND (b.state<>'DELETED' OR b.accounted_bytes<>0)))
 OR EXISTS(SELECT 1 FROM app.physical_assets a JOIN `+restoreattachments.CurrentRows+` r ON r.asset_id=a.id AND r.restore_id=$1
 LEFT JOIN app.restore_transfer_sources t ON t.asset_id=a.id AND t.restore_id=$1
 WHERE r.response->>'continuation' IS NOT NULL AND
 (t.asset_id IS NULL OR t.owner_id<>a.owner_id OR t.memory_id<>a.memory_id OR t.upload_id<>a.upload_id
 OR t.state NOT IN ('AWAITING_UPLOAD','VERIFYING','PROCESSING','FAILED','READY','CANCELLED','PURGING','PURGED')
 OR (t.state IN ('CANCELLED','PURGING','PURGED') AND r.response->>'continuation'<>'REMOVED')))
 OR EXISTS(SELECT 1 FROM `+restoreattachments.CurrentRows+` r LEFT JOIN app.physical_assets a ON a.id=r.asset_id
 WHERE r.restore_id=$1 AND a.id IS NULL AND
 (r.response->>'terminal' IS DISTINCT FROM 'true' OR r.response->'result'->>'state' NOT IN ('CANCELLED','PURGED')))`, stamp.RestoreID, stamp.Epoch, stamp.JournalDigest).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("physical attachment coverage or metadata mismatch")
	}
	return nil
}
