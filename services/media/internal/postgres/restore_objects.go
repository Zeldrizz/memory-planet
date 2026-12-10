package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func restoreStorageFence(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	if !target.Valid() {
		return errors.New("invalid isolated restore storage target")
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if stamp.RestoreID != target.RestoreID {
		return errors.New("verified privacy replay required before restoring bytes")
	}

	return nil
}

// Negative Media lifecycles are authoritative even when their old physical
// cleanup had not finished at the backup cut. They never authorize copying.
const restoreBlobEligible = `NOT EXISTS(SELECT 1 FROM app.storage_accounts q WHERE q.owner_id=b.owner_id AND q.tombstoned)
 AND NOT EXISTS(SELECT 1 FROM app.physical_assets a WHERE (a.id=b.asset_id OR a.original_blob_id=b.id)
 AND a.state IN ('CANCELLED','PURGING','PURGED'))
 AND NOT EXISTS(SELECT 1 FROM app.archive_workflows w WHERE w.id=b.archive_workflow_id AND w.state='CLOSED')`

// PlanRestoreObjects keeps the mapping immutable across retries and binds it to
// a new bucket. Bytes deleted by privacy replay are excluded before any copying.
func PlanRestoreObjects(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	if err := restoreStorageFence(ctx, tx, target); err != nil {
		return err
	}
	var previous wire.StorageTarget
	var sealedDigest, currentDigest string
	if err := tx.QueryRow(ctx, `SELECT replay_digest FROM runtime.recovery_barrier WHERE singleton`).
		Scan(&currentDigest); err != nil {
		return err
	}
	err := tx.QueryRow(ctx, `SELECT restore_id::text,source_bucket,target_bucket,journal_digest,coalesce(replica_id::text,'') FROM app.restore_storage WHERE restore_id=$1`, target.RestoreID).
		Scan(&previous.RestoreID, &previous.SourceBucket, &previous.TargetBucket, &sealedDigest, &previous.ReplicaID)
	if err == nil {
		if sealedDigest != currentDigest {
			return errors.New("journal advanced after object plan; new isolated restore target required")
		}
		if previous != target {
			return errors.New("restore storage target is immutable")
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var invalid bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.blob_objects b WHERE state='AVAILABLE'
  AND (health<>'HEALTHY' OR sha256 IS NULL OR actual_bytes IS NULL) AND `+restoreBlobEligible+`)`).Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("available restore object lacks integrity evidence")
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_storage(singleton,restore_id,source_bucket,target_bucket,journal_digest,replica_id)
  VALUES(true,$1,$2,$3,$4,nullif($5,'')::uuid)`,
		target.RestoreID,
		target.SourceBucket,
		target.TargetBucket,
		currentDigest,
		target.ReplicaID,
	); err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_objects(restore_id,blob_id,source_key,target_key,bytes,sha256)
  SELECT $1,b.id,object_key,$2||b.id::text,actual_bytes,sha256
  FROM app.blob_objects b WHERE state IN ('AVAILABLE','RETIRED') AND health='HEALTHY'
  AND sha256 IS NOT NULL AND actual_bytes IS NOT NULL AND `+restoreBlobEligible,
		target.RestoreID, target.Key(""),
	)
	return err
}

func RestoreObjectsPage(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	after string,
) (wire.ObjectPage, error) {
	out := wire.ObjectPage{Storage: target, Items: []wire.Object{}}
	if after != "" {
		id, err := uuid.Parse(after)
		if err != nil || id == uuid.Nil || id.String() != after {
			return out, errors.New("invalid restore page cursor")
		}
	}
	if err := PlanRestoreObjects(ctx, tx, target); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT blob_id::text,source_key,target_key,bytes,sha256 FROM app.restore_objects
  WHERE restore_id=$1 AND ($2='' OR blob_id>nullif($2,'')::uuid) ORDER BY blob_id LIMIT 129`,
		target.RestoreID,
		after,
	)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var o wire.Object
		if err = rows.Scan(&o.BlobID, &o.SourceKey, &o.TargetKey, &o.Bytes, &o.SHA256); err != nil {
			return out, err
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].BlobID
			break
		}
		out.Items = append(out.Items, o)
	}
	return out, rows.Err()
}

func AcknowledgeRestoreObjects(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	receipts []wire.ObjectReceipt,
) error {
	if err := PlanRestoreObjects(ctx, tx, target); err != nil {
		return err
	}
	if target.ReplicaID != "" {
		return errors.New("signed replica inventory is required for warm restoration")
	}
	if len(receipts) == 0 || len(receipts) > 128 {
		return errors.New("bounded object receipt batch required")
	}
	for _, receipt := range receipts {
		tag, err := tx.Exec(ctx, `UPDATE app.restore_objects SET verified_at=coalesce(verified_at,now())
   WHERE restore_id=$1 AND blob_id=$2 AND target_key=$3 AND bytes=$4 AND sha256=$5 AND write_claimed_at IS NOT NULL`,
			target.RestoreID, receipt.BlobID, receipt.TargetKey, receipt.Bytes, receipt.SHA256)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("restore object receipt mismatch")
		}
	}
	return nil
}

// CompleteRestoreObjects switches keys only after the complete local inventory
// has exact destination-read receipts. Traffic remains behind RESTORING.
func CompleteRestoreObjects(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	if err := PlanRestoreObjects(ctx, tx, target); err != nil {
		return err
	}
	var incomplete bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_objects WHERE restore_id=$1 AND
   (verified_at IS NULL OR ($2 AND NOT replica_pinned)))
  OR ($2 AND NOT EXISTS(SELECT 1 FROM app.restore_storage WHERE restore_id=$1 AND replica_manifest_sha256 IS NOT NULL))
  OR EXISTS(SELECT 1 FROM app.blob_objects b LEFT JOIN app.restore_objects r ON r.blob_id=b.id AND r.restore_id=$1
   WHERE b.state='AVAILABLE' AND `+restoreBlobEligible+` AND (r.blob_id IS NULL OR b.sha256<>r.sha256 OR b.actual_bytes<>r.bytes))`,
		target.RestoreID, target.ReplicaID != "").
		Scan(&incomplete); err != nil {
		return err
	}
	if incomplete {
		return errors.New("restore destination inventory is incomplete")
	}
	if _, err := tx.Exec(ctx, `UPDATE app.blob_objects b SET object_key=r.target_key,
  recovery_epoch=(SELECT restore_epoch FROM runtime.recovery_barrier WHERE singleton)
  FROM app.restore_objects r WHERE b.id=r.blob_id AND r.restore_id=$1 AND r.verified_at IS NOT NULL`, target.RestoreID); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`UPDATE app.restore_storage SET verified_at=coalesce(verified_at,now()) WHERE singleton AND restore_id=$1`,
		target.RestoreID,
	)
	return err
}
