package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// ClaimRestoreWrite commits once per physical key before any S3 operation. A
// lost response consumes the admission; retry can only GET the same key or
// explicitly allocate a fresh attempt. Never release this claim on a timeout.
func ClaimRestoreWrite(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	item wire.Object,
) (bool, error) {
	if err := PlanRestoreObjects(ctx, tx, target); err != nil {
		return false, err
	}
	if err := requireRestoreWritesOpen(ctx, tx, target); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE app.restore_objects SET write_claimed_at=clock_timestamp()
 WHERE restore_id=$1 AND blob_id=$2 AND source_key=$3 AND target_key=$4 AND bytes=$5 AND sha256=$6
 AND write_claimed_at IS NULL AND verified_at IS NULL`, target.RestoreID, item.BlobID, item.SourceKey, item.TargetKey, item.Bytes, item.SHA256)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() != 1 {
		return false, nil
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.restore_object_attempts(restore_id,blob_id,target_key,bytes,sha256)
 VALUES($1,$2,$3,$4,$5)`, target.RestoreID, item.BlobID, item.TargetKey, item.Bytes, item.SHA256)
	return err == nil, err
}

// RetryRestoreObject abandons one exact unverified attempt, never its bytes.
// Any late completion lands at the abandoned key. Its old receipt is rejected.
// A repeated command with the same previous key returns the current replacement.
func RetryRestoreObject(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	previous wire.Object,
) (wire.Object, error) {
	var out wire.Object
	if err := PlanRestoreObjects(ctx, tx, target); err != nil {
		return out, err
	}
	if err := requireRestoreWritesOpen(ctx, tx, target); err != nil {
		return out, err
	}
	var claimed, verified bool
	err := tx.QueryRow(ctx, `SELECT blob_id::text,source_key,target_key,bytes,sha256,
 write_claimed_at IS NOT NULL,verified_at IS NOT NULL FROM app.restore_objects
 WHERE restore_id=$1 AND blob_id=$2 FOR UPDATE`, target.RestoreID, previous.BlobID).
		Scan(&out.BlobID, &out.SourceKey, &out.TargetKey, &out.Bytes, &out.SHA256, &claimed, &verified)
	if err != nil {
		return out, err
	}
	if out.SourceKey != previous.SourceKey || out.Bytes != previous.Bytes || out.SHA256 != previous.SHA256 ||
		verified {
		return out, errors.New("restore retry binding mismatch or already verified")
	}
	if out.TargetKey != previous.TargetKey {
		var abandoned bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_object_attempts
   WHERE restore_id=$1 AND blob_id=$2 AND target_key=$3 AND abandoned_at IS NOT NULL)`,
			target.RestoreID, previous.BlobID, previous.TargetKey).Scan(&abandoned)
		if err != nil {
			return out, err
		}
		if !abandoned {
			return out, errors.New("unknown restore attempt")
		}
		return out, nil
	}
	if !claimed {
		return out, errors.New("restore attempt has not been consumed")
	}
	out.TargetKey = target.Key(out.BlobID) + "/attempts/" + uuid.NewString()
	if _, err = tx.Exec(ctx, `UPDATE app.restore_object_attempts SET abandoned_at=coalesce(abandoned_at,now())
 WHERE restore_id=$1 AND blob_id=$2 AND target_key=$3`, target.RestoreID, out.BlobID, previous.TargetKey); err != nil {
		return out, err
	}
	_, err = tx.Exec(ctx, `UPDATE app.restore_objects SET target_key=$3,write_claimed_at=NULL
 WHERE restore_id=$1 AND blob_id=$2`, target.RestoreID, out.BlobID, out.TargetKey)
	return out, err
}
