package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func retireFailedVariants(ctx context.Context, tx pgx.Tx, asset processing.Asset, epoch string) error {
	id := uuid.NewString()
	err := tx.QueryRow(ctx, `INSERT INTO app.variant_retirements(id,asset_id,owner_id,generation,recovery_epoch,reason)
        VALUES($1,$2,$3,$4,$5,'FAILED_ATTEMPT') ON CONFLICT(asset_id,generation,reason) DO UPDATE
        SET id=app.variant_retirements.id RETURNING id::text`, id, asset.ID, asset.OwnerID, asset.Generation, epoch).
		Scan(&id)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE app.blob_objects b SET state='RETIRED',retirement_id=$2
        WHERE b.asset_id=$1 AND b.purpose='VARIANT' AND b.state IN ('RESERVED','AVAILABLE')
        AND NOT EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.physical_assets a ON a.id=v.asset_id
            WHERE v.blob_id=b.id AND v.manifest_id=a.manifest_id)`, asset.ID, id)
	if err != nil {
		return err
	}
	return completeReprocess(ctx, tx, asset)
}

// Job failure and process crashes must converge to an observable FAILED asset.
// Each bounded candidate is rechecked under owner -> asset -> job locks; stale
// failed attempts cannot overwrite a newer retry, cancellation or READY result.
func (s *Store) ReconcileFailedMedia(ctx context.Context) error {
	type candidate struct{ owner, asset, job string }
	var candidates []candidate
	rows, err := s.Pool.Query(ctx, `SELECT j.owner_id::text,j.aggregate_id::text,j.id::text
        FROM app.jobs j JOIN app.physical_assets a ON a.id=j.aggregate_id
        WHERE j.state='FAILED' AND j.kind IN ('MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','MEDIA_PROCESS')
        AND a.generation=j.aggregate_generation AND a.state IN ('VERIFYING','PROCESSING') AND a.recovery_epoch=$1
        ORDER BY j.updated_at,j.id LIMIT 32`, s.Epoch)
	if err != nil {
		return Translate(err)
	}
	for rows.Next() {
		var item candidate
		if err = rows.Scan(&item.owner, &item.asset, &item.job); err != nil {
			rows.Close()
			return err
		}
		candidates = append(candidates, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, item := range candidates {
		err = s.InTx(ctx, func(tx pgx.Tx) error {
			var owner string
			if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 AND NOT tombstoned FOR UPDATE`, item.owner).
				Scan(&owner); err != nil {
				return err
			}
			asset := processing.Asset{ID: item.asset, OwnerID: owner}
			if err := tx.QueryRow(ctx, `SELECT generation,upload_id::text FROM app.physical_assets WHERE id=$1 AND owner_id=$2
                AND state IN ('VERIFYING','PROCESSING') AND recovery_epoch=$3 FOR UPDATE`, item.asset, owner, s.Epoch).
				Scan(&asset.Generation, &asset.UploadID); err != nil {
				return err
			}
			var id string
			if err := tx.QueryRow(ctx, `SELECT id::text FROM app.jobs WHERE id=$1 AND state='FAILED' AND aggregate_generation=$2 FOR SHARE`, item.job, asset.Generation).
				Scan(&id); err != nil {
				return err
			}
			if err := settleQuota(ctx, tx, asset); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`UPDATE app.physical_assets SET state='FAILED',failure_code='processing_interrupted',
                revision=revision+1,updated_at=now() WHERE id=$1`,
				asset.ID,
			); err != nil {
				return err
			}
			if err := retireFailedVariants(ctx, tx, asset, s.Epoch); err != nil {
				return err
			}
			return enqueueResult(ctx, tx, asset.ID)
		})
		if errors.Is(err, pgx.ErrNoRows) || fault.Code(err) == "resource_not_found" {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}
