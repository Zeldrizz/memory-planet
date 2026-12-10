package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// Every predicate is local owner authority. An old RETIRED flag alone is not
// permission to delete a restored object. The owning graph/workflow must close.
const restoredTerminalObject = `(EXISTS(SELECT 1 FROM app.physical_assets a JOIN app.restore_attachments r
 ON r.asset_id=a.id AND r.restore_id=$1 WHERE (a.id=b.asset_id OR a.original_blob_id=b.id)
 AND a.owner_id=b.owner_id AND a.recovery_epoch=$2 AND a.state IN ('PURGING','PURGED','CANCELLED')
 AND r.response->>'terminal'='true') OR EXISTS(SELECT 1 FROM app.archive_workflows w
 JOIN app.restore_archive_closures c ON c.workflow_id=w.id AND c.restore_id=$1
 WHERE w.id=b.archive_workflow_id AND w.owner_id=b.owner_id AND w.state='CLOSED' AND w.recovery_epoch=$2))`

// A terminal owner cannot authorize deletion of bytes referenced by a different
// surviving asset, even if corrupted metadata links both to one blob.
const noLiveRestoreReferences = `NOT EXISTS(SELECT 1 FROM app.physical_assets live
 WHERE live.state NOT IN ('PURGING','PURGED','CANCELLED') AND
 (live.id=b.asset_id OR live.original_blob_id=b.id OR EXISTS(
 SELECT 1 FROM app.physical_variants v WHERE v.asset_id=live.id AND v.blob_id=b.id)))`

func restoreGarbageFence(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) (wire.Stamp, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return stamp, err
	}
	if err = PlanRestoreObjects(ctx, tx, target); err != nil {
		return stamp, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return stamp, err
	}
	if err = verifyRestoreSourcePins(ctx, tx, stamp); err != nil {
		return stamp, err
	}
	return stamp, nil
}

func RestoreGarbagePage(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	after string,
) (wire.ObjectPage, error) {
	out := wire.ObjectPage{Storage: target, Items: []wire.Object{}}
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid garbage cursor")
	}
	stamp, err := restoreGarbageFence(ctx, tx, target)
	if err != nil {
		return out, err
	}
	rows, err := tx.Query(ctx, `SELECT b.id::text,o.source_key,o.target_key,o.bytes,o.sha256
 FROM app.blob_objects b JOIN app.restore_objects o ON o.blob_id=b.id AND o.restore_id=$1
 WHERE b.state<>'DELETED' AND `+restoredTerminalObject+`
 AND ($3='' OR b.id>nullif($3,'')::uuid) ORDER BY b.id LIMIT 129`, stamp.RestoreID, stamp.Epoch, after)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var item wire.Object
		if err = rows.Scan(
			&item.BlobID,
			&item.SourceKey,
			&item.TargetKey,
			&item.Bytes,
			&item.SHA256,
		); err != nil {
			return out, err
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].BlobID
			break
		}
		out.Items = append(out.Items, item)
	}
	return out, rows.Err()
}

func ClaimRestoreGarbage(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	item wire.Object,
) (wire.ObjectDeletion, error) {
	out := wire.ObjectDeletion{
		BlobID:    item.BlobID,
		TargetKey: item.TargetKey,
		Bytes:     item.Bytes,
		SHA256:    item.SHA256,
	}
	stamp, err := restoreGarbageFence(ctx, tx, target)
	if err != nil {
		return out, err
	}
	if !discovery.ValidID(item.BlobID) || !target.OwnsKey(item.BlobID, item.TargetKey) {
		return out, errors.New("garbage key outside destination")
	}
	var valid bool
	err = tx.QueryRow(ctx, `SELECT o.source_key=$4 AND o.target_key=$5 AND o.bytes=$6 AND o.sha256=$7
 AND o.verified_at IS NOT NULL AND (o.write_claimed_at IS NOT NULL OR o.replica_pinned) AND b.object_key=o.target_key AND b.actual_bytes=o.bytes AND b.sha256=o.sha256
 AND b.recovery_epoch=$2 AND b.state IN ('AVAILABLE','RETIRED','DELETE_CLAIMED')
 AND NOT EXISTS(SELECT 1 FROM app.blob_pins p JOIN app.pin_workflows w ON w.id=p.workflow_id WHERE p.blob_id=b.id AND w.state='ACTIVE')
 AND `+restoredTerminalObject+` AND `+noLiveRestoreReferences+`
 FROM app.blob_objects b JOIN app.restore_objects o ON o.blob_id=b.id AND o.restore_id=$1
 WHERE b.id=$3 FOR UPDATE OF b`, stamp.RestoreID, stamp.Epoch, item.BlobID, item.SourceKey, item.TargetKey, item.Bytes, item.SHA256).Scan(&valid)
	if err != nil {
		return out, err
	}
	if !valid {
		return out, errors.New("restored object is live, pinned or not verified")
	}
	var previous wire.ObjectDeletion
	err = tx.QueryRow(ctx, `SELECT blob_id::text,target_key,token::text,bytes,sha256 FROM app.restore_object_deletions WHERE restore_id=$1 AND blob_id=$2`, stamp.RestoreID, item.BlobID).
		Scan(&previous.BlobID, &previous.TargetKey, &previous.Token, &previous.Bytes, &previous.SHA256)
	if err == nil {
		out.Token = previous.Token
		if out != previous {
			return out, errors.New("garbage claim changed")
		}
	} else if errors.Is(err, pgx.ErrNoRows) {
		out.Token = uuid.NewString()
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.restore_object_deletions(restore_id,blob_id,token,target_key,bytes,sha256) VALUES($1,$2,$3,$4,$5,$6)`,
			stamp.RestoreID,
			out.BlobID,
			out.Token,
			out.TargetKey,
			out.Bytes,
			out.SHA256,
		)
		if err != nil {
			return out, err
		}
	} else {
		return out, err
	}
	result, err := tx.Exec(
		ctx,
		`UPDATE app.blob_objects SET state='DELETE_CLAIMED',delete_claim=$2 WHERE id=$1 AND (delete_claim IS NULL OR delete_claim=$2)`,
		out.BlobID,
		out.Token,
	)
	if err == nil && result.RowsAffected() != 1 {
		err = errors.New("conflicting deletion claim")
	}
	return out, err
}

func AcknowledgeRestoreGarbage(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	in wire.ObjectDeletion,
) error {
	stamp, err := restoreGarbageFence(ctx, tx, target)
	if err != nil {
		return err
	}
	if !discovery.ValidID(in.BlobID) || !discovery.ValidID(in.Token) ||
		!target.OwnsKey(in.BlobID, in.TargetKey) {
		return errors.New("invalid deletion receipt")
	}
	var matches, done bool
	err = tx.QueryRow(ctx, `SELECT d.token=$3 AND d.target_key=$4 AND d.bytes=$5 AND d.sha256=$6
 AND b.object_key=d.target_key AND b.delete_claim=d.token AND b.recovery_epoch=$2
 AND b.actual_bytes=d.bytes AND b.sha256=d.sha256
 AND ((d.deleted_at IS NULL AND b.state='DELETE_CLAIMED') OR
      (d.deleted_at IS NOT NULL AND b.state='DELETED' AND b.accounted_bytes=0 AND b.deleted_at IS NOT NULL))
 AND NOT EXISTS(SELECT 1 FROM app.blob_pins p JOIN app.pin_workflows w ON w.id=p.workflow_id WHERE p.blob_id=b.id AND w.state='ACTIVE')
 AND `+restoredTerminalObject+` AND `+noLiveRestoreReferences+`,d.deleted_at IS NOT NULL
 FROM app.restore_object_deletions d JOIN app.blob_objects b ON b.id=d.blob_id
 WHERE d.restore_id=$1 AND d.blob_id=$7 FOR UPDATE OF b,d`, stamp.RestoreID, stamp.Epoch, in.Token, in.TargetKey, in.Bytes, in.SHA256, in.BlobID).Scan(&matches, &done)
	if err != nil {
		return err
	}
	if !matches {
		return errors.New("deletion receipt mismatch")
	}
	if done {
		return nil
	}
	result, err := tx.Exec(
		ctx,
		`UPDATE app.storage_accounts q SET committed_bytes=committed_bytes-b.accounted_bytes,
 version=version+1,usage_revision=usage_revision+1,updated_at=now()
 FROM app.blob_objects b WHERE b.id=$1 AND q.owner_id=b.owner_id AND q.committed_bytes>=b.accounted_bytes`,
		in.BlobID,
	)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return errors.New("deletion accounting mismatch")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.blob_objects SET state='DELETED',accounted_bytes=0,deleted_at=coalesce(deleted_at,now()) WHERE id=$1`,
		in.BlobID,
	); err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_object_deletions SET deleted_at=now() WHERE restore_id=$1 AND blob_id=$2`,
		stamp.RestoreID,
		in.BlobID,
	)
	return err
}

func CompleteRestoreGarbage(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	stamp, err := restoreGarbageFence(ctx, tx, target)
	if err != nil {
		return err
	}
	var pending bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.blob_objects b WHERE b.state<>'DELETED' AND `+restoredTerminalObject+`)
 OR EXISTS(SELECT 1 FROM app.restore_object_deletions d JOIN app.blob_objects b ON b.id=d.blob_id
 WHERE d.restore_id=$1 AND (d.deleted_at IS NULL OR b.state<>'DELETED' OR b.accounted_bytes<>0
 OR b.deleted_at IS NULL OR b.delete_claim IS DISTINCT FROM d.token OR b.object_key<>d.target_key
 OR b.actual_bytes IS DISTINCT FROM d.bytes OR b.sha256 IS DISTINCT FROM d.sha256 OR b.recovery_epoch<>$2))`, stamp.RestoreID, stamp.Epoch).
		Scan(&pending)
	if err != nil {
		return err
	}
	if pending {
		return errors.New("terminal destination objects remain")
	}
	return nil
}
