package postgres

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/economy"
	wire "memoryplanet/contracts/recovery"
)

func verifyKnownRestoreJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.jobs WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')
 AND kind NOT IN ('UPLOAD_INIT','UPLOAD_COMPLETE','UPLOAD_CANCEL','MEDIA_PROCESS','MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO',
 'MEDIA_ATTACHMENT','ATTACHMENT_CLEANUP','ACTION_RECEIPT','MEDIA_ECONOMY','PRIVACY_JOURNAL','ACCOUNT_CLEANUP','ASSET_RESULT','QUOTA_RECEIPT'))`).
		Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("unsupported Media recovery work")
	}
	return nil
}

// Immutable admissions retain their original epoch. A committed original purge
// must still have its own verified journal receipt and the retained rendition.
func verifyEconomyRequests(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	rows, err := tx.Query(ctx, `SELECT r.admission,r.admission_hash,c.receipt,
 coalesce(c.id=r.id AND c.owner_id=r.owner_id AND c.recovery_epoch=r.recovery_epoch AND c.admission_hash=r.admission_hash
 AND r.id::text=r.admission->>'id' AND r.owner_id::text=r.admission->'fence'->>'owner_id'
 AND r.asset_id::text=r.admission->'fence'->>'asset_id' AND r.variant_id::text=r.admission->>'variant_id'
 AND r.manifest_id::text=r.admission->>'manifest_id' AND r.recovery_epoch::text=r.admission->'fence'->>'recovery_epoch'
 AND r.generation=(r.admission->'fence'->>'asset_generation')::bigint
 AND r.memory_generation=(r.admission->'fence'->>'memory_generation')::bigint
 AND r.owner_generation=(r.admission->'fence'->>'owner_generation')::bigint
 AND a.owner_id=r.owner_id AND a.original_blob_id=r.original_blob_id
 AND a.upload_id::text=r.admission->'fence'->>'upload_id' AND a.memory_id::text=r.admission->'fence'->>'memory_id',false)
 FROM app.economy_requests r LEFT JOIN app.economy_commands c ON c.id=r.id
 LEFT JOIN app.physical_assets a ON a.id=r.asset_id ORDER BY r.id`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var admission economy.Admission
		var hash []byte
		var receipt *economy.Receipt
		var bound bool
		if err = rows.Scan(&admission, &hash, &receipt, &bound); err != nil {
			break
		}
		item := wire.EconomyAdmission{Stamp: stamp, Admission: admission}
		if !bound || !item.Valid() || admission.Cancel || item.Hash() != hex.EncodeToString(hash) ||
			receipt == nil ||
			receipt.ID != admission.ID ||
			receipt.AdmissionHash != item.Hash() ||
			receipt.ErrorCode != "" {
			err = errors.New("physical economy request lacks matching accepted admission")
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	var invalid bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.economy_requests r
 LEFT JOIN app.privacy_intents p ON p.id=r.privacy_intent_id
 LEFT JOIN app.privacy_replays x ON x.event_id=p.id
 JOIN app.physical_assets a ON a.id=r.asset_id
 JOIN app.blob_objects b ON b.id=r.original_blob_id
 WHERE r.state='APPLIED' AND (
 p.id IS NULL OR p.state IS DISTINCT FROM 'DURABLE' OR p.action IS DISTINCT FROM 'MEDIA_ORIGINAL_PURGE'
 OR p.owner_id IS DISTINCT FROM r.owner_id OR p.envelope_hash IS DISTINCT FROM p.journal_reference
 OR x.envelope_digest IS DISTINCT FROM p.envelope_hash OR x.event_id IS NULL
 OR p.targets->>'asset_id' IS DISTINCT FROM r.asset_id::text
 OR p.targets->>'original_blob_id' IS DISTINCT FROM r.original_blob_id::text
 OR p.targets->>'variant_id' IS DISTINCT FROM r.variant_id::text
 OR (
  ((convert_from(p.envelope,'UTF8')::jsonb->>'schema_version')::int=2
   AND p.targets->>'manifest_id'=r.manifest_id::text
   AND p.targets->>'economy_request_id'=r.id::text)
  OR (coalesce((convert_from(p.envelope,'UTF8')::jsonb->>'schema_version')::int,0)=0
   AND coalesce(convert_from(p.envelope,'UTF8')::jsonb->>'producer','')=''
   AND NOT (p.targets ? 'manifest_id') AND NOT (p.targets ? 'economy_request_id')
   AND (SELECT count(*) FROM app.economy_requests legacy WHERE legacy.privacy_intent_id=p.id)=1)
 ) IS NOT TRUE
 OR b.state<>'DELETED' OR b.accounted_bytes<>0 OR a.original_available
 OR (a.state NOT IN ('PURGING','PURGED','CANCELLED') AND
 (a.economy_variant_id IS DISTINCT FROM r.variant_id OR a.source_quality<>'OPTIMIZED'
 OR NOT EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.blob_objects vb ON vb.id=v.blob_id
 JOIN app.restore_objects o ON o.blob_id=vb.id AND o.restore_id=$1
 WHERE v.id=r.variant_id AND v.asset_id=a.id AND v.manifest_id=a.manifest_id
 AND v.manifest_id=r.manifest_id AND v.metadata_sanitized AND vb.id<>b.id AND vb.owner_id=r.owner_id
 AND vb.state='AVAILABLE' AND vb.health='HEALTHY' AND vb.recovery_epoch=$2 AND o.verified_at IS NOT NULL
 AND o.target_key=vb.object_key AND o.sha256=vb.sha256 AND o.bytes=vb.actual_bytes
 AND vb.sha256=v.sha256 AND vb.actual_bytes=v.bytes)))))`, stamp.RestoreID, stamp.Epoch).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errors.New("applied economy request lacks verified deletion and retained copy")
	}
	return nil
}
