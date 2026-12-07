package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// Paging uses target keys because several abandoned attempts can belong to the
// same blob. Verified replacement keys are excluded by an authoritative join.
func RestoreAbandonedPage(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	after string,
) (wire.ObjectPage, error) {
	out := wire.ObjectPage{Storage: target, Items: []wire.Object{}}
	if len(after) > 512 {
		return out, errors.New("invalid abandoned copy cursor")
	}
	if err := restoreQuiescenceFence(ctx, tx, target); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT a.blob_id::text,r.source_key,a.target_key,a.bytes,a.sha256 FROM app.restore_object_attempts a
 JOIN app.restore_objects r USING(restore_id,blob_id) WHERE a.restore_id=$1 AND a.abandoned_at IS NOT NULL AND a.cleaned_at IS NULL AND a.target_key>$2
 ORDER BY a.target_key LIMIT 129`,
		target.RestoreID,
		after,
	)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var v wire.Object
		if err = rows.Scan(&v.BlobID, &v.SourceKey, &v.TargetKey, &v.Bytes, &v.SHA256); err != nil {
			return out, err
		}
		if !target.OwnsKey(v.BlobID, v.TargetKey) {
			return out, errors.New("abandoned copy escapes restore namespace")
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].TargetKey
			break
		}
		out.Items = append(out.Items, v)
	}
	return out, rows.Err()
}

func ClaimRestoreAbandoned(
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
	if err := restoreQuiescenceFence(ctx, tx, target); err != nil {
		return out, err
	}
	if !target.OwnsKey(item.BlobID, item.TargetKey) {
		return out, errors.New("invalid abandoned key")
	}
	var prior *string
	var matches bool
	err := tx.QueryRow(ctx, `SELECT a.delete_token::text,a.bytes=$4 AND a.sha256=$5 AND r.source_key=$6 AND a.abandoned_at IS NOT NULL
 AND r.target_key<>a.target_key AND r.verified_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM app.blob_objects b WHERE b.object_key=a.target_key)
 FROM app.restore_object_attempts a JOIN app.restore_objects r USING(restore_id,blob_id)
 WHERE a.restore_id=$1 AND a.blob_id=$2 AND a.target_key=$3 FOR UPDATE OF a`, target.RestoreID, item.BlobID, item.TargetKey, item.Bytes, item.SHA256, item.SourceKey).
		Scan(&prior, &matches)
	if err != nil {
		return out, err
	}
	if !matches {
		return out, errors.New("abandoned attempt identity changed or still referenced")
	}
	if prior != nil {
		out.Token = *prior
		return out, nil
	}
	out.Token = uuid.NewString()
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_object_attempts SET delete_token=$3 WHERE restore_id=$1 AND target_key=$2`,
		target.RestoreID,
		item.TargetKey,
		out.Token,
	)
	return out, err
}

func AcknowledgeRestoreAbandoned(
	ctx context.Context,
	tx pgx.Tx,
	target wire.StorageTarget,
	r wire.ObjectDeletion,
) error {
	if err := restoreQuiescenceFence(ctx, tx, target); err != nil {
		return err
	}
	if !target.OwnsKey(r.BlobID, r.TargetKey) {
		return errors.New("invalid abandoned deletion key")
	}
	tag, err := tx.Exec(
		ctx,
		`UPDATE app.restore_object_attempts a SET cleaned_at=coalesce(cleaned_at,clock_timestamp())
 FROM app.restore_objects o WHERE a.restore_id=$1 AND a.blob_id=$2 AND a.target_key=$3 AND a.delete_token=$4 AND a.bytes=$5 AND a.sha256=$6
 AND a.abandoned_at IS NOT NULL AND o.restore_id=a.restore_id AND o.blob_id=a.blob_id AND o.target_key<>a.target_key AND o.verified_at IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM app.blob_objects b WHERE b.object_key=a.target_key)`,
		target.RestoreID,
		r.BlobID,
		r.TargetKey,
		r.Token,
		r.Bytes,
		r.SHA256,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("abandoned deletion acknowledgment mismatch")
	}
	return nil
}

func CompleteRestoreAbandoned(ctx context.Context, tx pgx.Tx, target wire.StorageTarget) error {
	if err := restoreQuiescenceFence(ctx, tx, target); err != nil {
		return err
	}
	var pending bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_object_attempts WHERE restore_id=$1 AND abandoned_at IS NOT NULL AND cleaned_at IS NULL)`, target.RestoreID).
		Scan(&pending)
	if err != nil {
		return err
	}
	if pending {
		return errors.New("abandoned writes remain")
	}
	return nil
}
