package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

// ReplayRestriction excludes deleted bytes from the isolated target. It never
// deletes from source storage; source keys have no authority after a restore.
func ReplayRestriction(ctx context.Context, tx pgx.Tx, event privacysink.Verified, t wire.Restriction) error {
	i := event.Intent
	switch i.Action {
	case "ACCOUNT_DELETE":
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,tombstoned,limit_bytes)
   VALUES($1,greatest($2::bigint,1),1,true,0) ON CONFLICT(owner_id) DO UPDATE SET tombstoned=true,
   generation=greatest(app.storage_accounts.generation,$2),updated_at=now()`,
			i.OwnerID,
			i.Generation,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE app.physical_assets SET state='PURGING',original_available=false,
   generation=generation+1,revision=revision+1 WHERE owner_id=$1 AND state NOT IN ('PURGING','PURGED')`, i.OwnerID); err != nil {
			return err
		}
		return withholdRestoreBlobs(ctx, tx, event, `owner_id=$1`, []any{i.OwnerID})
	case "MEMORY_PURGE":
		if _, err := tx.Exec(ctx, `UPDATE app.physical_assets SET state='PURGING',original_available=false,
   generation=generation+1,revision=revision+1 WHERE owner_id=$1 AND memory_id=$2
   AND state NOT IN ('PURGING','PURGED')`, i.OwnerID, t.MemoryID); err != nil {
			return err
		}
		return withholdRestoreBlobs(ctx, tx, event, `owner_id=$1 AND asset_id IN
   (SELECT id FROM app.physical_assets WHERE owner_id=$1 AND memory_id=$2)`, []any{i.OwnerID, t.MemoryID})
	case "MEDIA_PURGE":
		if _, err := tx.Exec(ctx, `UPDATE app.physical_assets SET state='PURGING',original_available=false,
   generation=generation+1,revision=revision+1 WHERE owner_id=$1 AND id=$2
   AND state NOT IN ('PURGING','PURGED')`, i.OwnerID, t.AssetID); err != nil {
			return err
		}
		return withholdRestoreBlobs(
			ctx,
			tx,
			event,
			`owner_id=$1 AND asset_id=$2`,
			[]any{i.OwnerID, t.AssetID},
		)
	case "MEDIA_ORIGINAL_PURGE":
		return replayOriginalPurge(ctx, tx, event, t)
	}
	return nil
}

// The predicate and arguments come only from the closed literal cases above.
// DELETED means absent in this new namespace, not a claim on the old bucket.
func withholdRestoreBlobs(
	ctx context.Context,
	tx pgx.Tx,
	event privacysink.Verified,
	predicate string,
	args []any,
) error {
	// Keep the receipt UUID out of generated SQL as a transaction parameter.
	params := append(append([]any{}, args...), event.Intent.ID)
	placeholder := "$2"
	if len(args) == 2 {
		placeholder = "$3"
	}
	_, err := tx.Exec(ctx, `UPDATE app.blob_objects SET state='DELETED',delete_claim=coalesce(delete_claim,`+
		placeholder+`::uuid),deleted_at=coalesce(deleted_at,now()) WHERE `+predicate+` AND state<>'DELETED'`, params...)
	return err
}

func replayOriginalPurge(
	ctx context.Context,
	tx pgx.Tx,
	event privacysink.Verified,
	t wire.Restriction,
) error {
	i := event.Intent
	var mismatch bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.physical_assets
  WHERE owner_id=$1 AND id=$2 AND original_blob_id<>$3)
  OR EXISTS(SELECT 1 FROM app.blob_objects WHERE owner_id=$1 AND id=$3 AND asset_id IS DISTINCT FROM $2::uuid)`,
		i.OwnerID, t.AssetID, t.OriginalBlobID).Scan(&mismatch); err != nil {
		return err
	}
	if mismatch {
		return errors.New("economy replay original ownership mismatch")
	}
	var present, retained bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.physical_assets a JOIN app.storage_accounts q
  ON q.owner_id=a.owner_id WHERE a.owner_id=$1 AND a.id=$2 AND a.original_blob_id=$3
  AND a.state NOT IN ('PURGING','PURGED','CANCELLED') AND NOT q.tombstoned),
  EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.blob_objects b ON b.id=v.blob_id
   JOIN app.physical_assets a ON a.id=v.asset_id WHERE a.owner_id=$1 AND a.id=$2 AND v.id=$4
   AND b.state='AVAILABLE' AND b.health='HEALTHY' AND b.owner_id=a.owner_id AND b.sha256=v.sha256 AND b.actual_bytes=v.bytes
   AND v.blob_id<>$3 AND v.metadata_sanitized
   AND ($5::uuid IS NULL OR v.manifest_id=$5))`, i.OwnerID, t.AssetID, t.OriginalBlobID, t.VariantID,
		optionalUUID(t.ManifestID)).Scan(&present, &retained); err != nil {
		return err
	}
	if present && !retained {
		return errors.New("backup lacks the retained economy rendition")
	}
	if present {
		if _, err := tx.Exec(ctx, `UPDATE app.physical_assets a SET economy_variant_id=v.id,
   original_available=false,source_quality='OPTIMIZED',generation=v.generation,
   manifest_id=v.manifest_id,revision=a.revision+1,updated_at=now() FROM app.physical_variants v
   WHERE a.owner_id=$1 AND a.id=$2 AND v.id=$3 AND v.asset_id=a.id`, i.OwnerID, t.AssetID, t.VariantID); err != nil {
			return err
		}
	}
	return withholdRestoreBlobs(ctx, tx, event, `owner_id=$1 AND id=$2`, []any{i.OwnerID, t.OriginalBlobID})
}

func optionalUUID(value string) any {
	if value == "" {
		return nil
	}
	return value
}
