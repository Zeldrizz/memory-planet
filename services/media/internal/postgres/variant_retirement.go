package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/processing"
)

func retireSupersededVariants(
	ctx context.Context,
	tx pgx.Tx,
	asset processing.Asset,
	manifest, epoch string,
) error {
	if _, err := tx.Exec(
		ctx,
		`INSERT INTO app.variant_retirements(id,asset_id,owner_id,generation,manifest_id,recovery_epoch)
        VALUES($1,$2,$3,$4,$1,$5)`,
		manifest,
		asset.ID,
		asset.OwnerID,
		asset.Generation,
		epoch,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE app.blob_objects b SET state='RETIRED',retirement_id=$2
        WHERE b.asset_id=$1 AND b.purpose='VARIANT' AND b.state IN ('RESERVED','AVAILABLE')
        AND NOT EXISTS(SELECT 1 FROM app.physical_variants v WHERE v.blob_id=b.id AND v.manifest_id=$2)`, asset.ID, manifest); err != nil {
		return err
	}
	return completeReprocess(ctx, tx, asset)
}

// The command is complete when the attempt reaches READY or FAILED. A failed
// codec result is delivered separately; ACCEPTED must not remain stuck forever.
func completeReprocess(ctx context.Context, tx pgx.Tx, asset processing.Asset) error {
	_, err := tx.Exec(ctx, `WITH completed AS (UPDATE app.attachment_actions SET state='COMPLETE'
        WHERE asset_id=$1 AND state='ACCEPTED' AND action->>'kind'='REPROCESS'
            AND (action->>'next_generation')::bigint=$2 RETURNING id)
        INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
        SELECT $3,'ACTION_RECEIPT','attachment_action',id,'action-receipt:'||id::text,2147483647 FROM completed
        ON CONFLICT(dedupe_key) DO NOTHING`, asset.ID, asset.Generation, asset.OwnerID)
	return err
}
