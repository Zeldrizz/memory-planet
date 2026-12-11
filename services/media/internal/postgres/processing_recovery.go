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
	rows, err := s.Pool.Query(ctx, `SELECT owner_id::text,aggregate_id::text,id::text FROM app.jobs
  WHERE owner_id IS NOT NULL AND aggregate_type='asset' AND state='FAILED' AND repair_completed_at IS NULL
    AND kind IN ('MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','MEDIA_PROCESS')
  ORDER BY updated_at,id LIMIT 32`)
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
		err = s.reconcileFailedMedia(ctx, item.owner, item.asset, item.job)
		if errors.Is(err, pgx.ErrNoRows) || fault.Code(err) == "resource_not_found" {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Stale failed attempts are acknowledged as inspected without modifying a
// newer asset generation. An actual failed attempt settles quota, asset state,
// retired variants and delivery work in the same owner transaction.
func (s *Store) reconcileFailedMedia(ctx context.Context, owner, assetID, jobID string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var generation int64
		var tombstoned bool
		if err := tx.QueryRow(ctx, `SELECT generation,tombstoned FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, owner).Scan(&generation, &tombstoned); err != nil {
			return err
		}
		asset := processing.Asset{ID: assetID, OwnerID: owner}
		var ownerGeneration int64
		var state string
		if err := tx.QueryRow(ctx, `SELECT generation,upload_id::text,owner_generation,state FROM app.physical_assets
    WHERE id=$1 AND owner_id=$2 AND recovery_epoch=$3 FOR UPDATE`, assetID, owner, s.Epoch).Scan(&asset.Generation, &asset.UploadID, &ownerGeneration, &state); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fault.Wrap("state_conflict", err)
			}
			return err
		}
		var failedGeneration int64
		err := tx.QueryRow(ctx, `SELECT aggregate_generation FROM app.jobs WHERE id=$1 AND owner_id=$2 AND aggregate_id=$3
    AND aggregate_type='asset' AND state='FAILED' AND repair_completed_at IS NULL
    AND kind IN ('MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','MEDIA_PROCESS') FOR UPDATE`, jobID, owner, assetID).Scan(&failedGeneration)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !tombstoned && ownerGeneration == generation && failedGeneration == asset.Generation && (state == "VERIFYING" || state == "PROCESSING") {
			if err := settleQuota(ctx, tx, asset.OwnerID, asset.ID, asset.UploadID); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE app.physical_assets SET state='FAILED',failure_code='processing_interrupted',revision=revision+1,updated_at=now() WHERE id=$1 AND owner_id=$2`, assetID, owner); err != nil {
				return err
			}
			if err := retireFailedVariants(ctx, tx, asset, s.Epoch); err != nil {
				return err
			}
			if err := enqueueResult(ctx, tx, assetID); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE app.jobs SET repair_completed_at=clock_timestamp() WHERE id=$1 AND owner_id=$2`, jobID, owner)
		return err
	})
}
