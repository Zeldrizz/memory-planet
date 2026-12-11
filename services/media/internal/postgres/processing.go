package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func lockMedia(ctx context.Context, tx pgx.Tx, job jobs.Job, epoch string) (processing.Asset, error) {
	var out processing.Asset
	if _, err := tx.Exec(ctx, `SELECT app.materialize_quota_accounts($1::uuid[])`, []string{job.OwnerID}); err != nil {
		return out, err
	}
	var tombstoned bool
	var ownerGeneration int64
	if err := tx.QueryRow(ctx, `SELECT tombstoned,generation FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, job.OwnerID).
		Scan(&tombstoned, &ownerGeneration); err != nil {
		return out, err
	}
	if tombstoned {
		return out, fault.New("state_conflict")
	}
	err := tx.QueryRow(ctx, `SELECT a.id::text,a.owner_id::text,a.memory_id::text,a.original_blob_id::text,b.object_key,
        a.kind,a.filename,a.state,u.expected_sha256,u.expected_bytes,a.generation,a.memory_generation,a.owner_generation,u.reservation_bytes,u.id::text
        FROM app.physical_assets a JOIN app.upload_sessions u ON u.id=a.upload_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
        JOIN app.blob_objects b ON b.id=a.original_blob_id AND b.owner_id=a.owner_id AND b.asset_id=a.id AND b.id=u.blob_id AND b.recovery_epoch=a.recovery_epoch
        WHERE a.id=$1 AND a.owner_id=$2 AND a.generation=$3 AND a.owner_generation=$4 AND a.recovery_epoch=$5
        AND a.state IN ('VERIFYING','PROCESSING','FAILED','READY') AND b.state IN ('RESERVED','AVAILABLE')
        FOR UPDATE OF a,u,b`, job.AggregateID, job.OwnerID, job.Generation, ownerGeneration, epoch).
		Scan(&out.ID, &out.OwnerID, &out.MemoryID, &out.BlobID, &out.Key, &out.Kind, &out.Filename, &out.State, &out.SHA256,
			&out.Bytes, &out.Generation, &out.MemoryGeneration, &out.OwnerGeneration, &out.Reservation, &out.UploadID)
	if err != nil {
		return out, err
	}
	return out, jobFence(ctx, tx, job)
}
func (s *Store) MediaWork(ctx context.Context, job jobs.Job) (processing.Asset, error) {
	var out processing.Asset
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = lockMedia(ctx, tx, job, s.Epoch)
		return err
	})
	return out, err
}
func (s *Store) MediaVerified(ctx context.Context, job jobs.Job, mime string, metadata map[string]any) error {
	data, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		asset, err := lockMedia(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if asset.State != "VERIFYING" && asset.State != "PROCESSING" {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='AVAILABLE',actual_bytes=$2,sha256=$3,mime=$4 WHERE id=$1`,
			asset.BlobID,
			asset.Bytes,
			asset.SHA256,
			mime,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='PROCESSING',original_available=true,metadata=$2,
            revision=revision+1,updated_at=now() WHERE id=$1`,
			asset.ID,
			data,
		); err != nil {
			return err
		}
		return enqueueResult(ctx, tx, asset.ID)
	})
}
func (s *Store) ReserveVariants(ctx context.Context, job jobs.Job, variants []processing.Variant) error {
	if len(variants) < 1 || len(variants) > 10 {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		asset, err := lockMedia(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if asset.State != "PROCESSING" {
			return fault.New("state_conflict")
		}
		var settled bool
		if err = tx.QueryRow(ctx, `SELECT reservation_settled FROM app.upload_sessions WHERE id=$1 FOR UPDATE`, asset.UploadID).
			Scan(&settled); err != nil {
			return err
		}
		var allocated int64
		if err = tx.QueryRow(ctx, `SELECT coalesce(sum(expected_bytes),0) FROM app.blob_objects
            WHERE asset_id=$1 AND purpose='VARIANT' AND state<>'DELETED'`, asset.ID).Scan(&allocated); err != nil {
			return err
		}
		var extra int64
		for _, variant := range variants {
			if variant.Bytes < 1 || variant.Bytes > 2<<30 || !processing.ValidHash(variant.SHA256) {
				return fault.New("invalid_request")
			}
			extra += variant.Bytes
		}
		required := max(int64(0), asset.Bytes+allocated+extra-asset.Reservation)
		if settled {
			required = extra
		}
		changed, err := tx.Exec(ctx, `UPDATE app.storage_accounts SET
            reserved_bytes=reserved_bytes+CASE WHEN $3 THEN 0 ELSE $2 END,
            committed_bytes=committed_bytes+CASE WHEN $3 THEN $2 ELSE 0 END,
            version=version+1,updated_at=now() WHERE owner_id=$1 AND committed_bytes+reserved_bytes+$2<=limit_bytes`, job.OwnerID, required, settled)
		if err != nil {
			return err
		}
		if changed.RowsAffected() != 1 {
			return fault.New("quota_exceeded")
		}
		if !settled && required > 0 {
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.upload_sessions SET reservation_bytes=reservation_bytes+$2 WHERE id=$1`,
				asset.UploadID,
				required,
			); err != nil {
				return err
			}
		}
		for _, variant := range variants {
			accounted := int64(0)
			if settled {
				accounted = variant.Bytes
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.blob_objects(id,owner_id,asset_id,purpose,object_key,expected_bytes,sha256,mime,
                accounted_bytes,recovery_epoch,write_job_id,write_lease_token) VALUES($1,$2,$3,'VARIANT',$4,$5,$6,$7,$8,$9,$10,$11)`,
				variant.BlobID,
				job.OwnerID,
				asset.ID,
				variant.Key,
				variant.Bytes,
				variant.SHA256,
				variant.Mime,
				accounted,
				s.Epoch,
				job.ID,
				job.LeaseToken,
			); err != nil {
				return err
			}
		}
		return nil
	})
}
func settleQuota(ctx context.Context, tx pgx.Tx, owner, asset, uploadID string) error {
	var settled bool
	var reserved int64
	if err := tx.QueryRow(ctx, `SELECT reservation_settled,reservation_bytes FROM app.upload_sessions WHERE id=$1 FOR UPDATE`, uploadID).
		Scan(&settled, &reserved); err != nil {
		return err
	}
	if settled {
		return nil
	}
	var charge int64
	if err := tx.QueryRow(ctx, `WITH charged AS (UPDATE app.blob_objects SET accounted_bytes=coalesce(actual_bytes,expected_bytes)
        WHERE asset_id=$1 AND state<>'DELETED' RETURNING accounted_bytes) SELECT coalesce(sum(accounted_bytes),0) FROM charged`, asset).
		Scan(&charge); err != nil {
		return err
	}
	if charge > reserved {
		return fmt.Errorf("physical allocations exceed held reservation")
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.storage_accounts SET committed_bytes=committed_bytes+$2,reserved_bytes=reserved_bytes-$3,
        version=version+1,updated_at=now() WHERE owner_id=$1`,
		owner,
		charge,
		reserved,
	); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`UPDATE app.upload_sessions SET reservation_settled=true WHERE id=$1`,
		uploadID,
	)
	return err
}

func (s *Store) PublishMedia(
	ctx context.Context,
	job jobs.Job,
	recipe string,
	variants []processing.Variant,
	metadata map[string]any,
) error {
	if len(variants) < 1 || len(variants) > 10 || recipe == "" {
		return fault.New("invalid_request")
	}
	data, err := json.Marshal(metadata)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		asset, err := lockMedia(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if asset.State == "READY" {
			return nil
		}
		if asset.State != "PROCESSING" {
			return fault.New("state_conflict")
		}
		manifest := uuid.NewString()
		for _, variant := range variants {
			if variant.Role != "DOWNLOAD" || asset.Kind != "ATTACHMENT" {
				tag, err := tx.Exec(
					ctx,
					`UPDATE app.blob_objects SET state='AVAILABLE',actual_bytes=expected_bytes
                    WHERE id=$1 AND asset_id=$2 AND state='RESERVED' AND write_job_id=$3 AND write_lease_token=$4
                        AND expected_bytes=$5 AND sha256=$6 AND object_key=$7`,
					variant.BlobID,
					asset.ID,
					job.ID,
					job.LeaseToken,
					variant.Bytes,
					variant.SHA256,
					variant.Key,
				)
				if err != nil {
					return err
				}
				if tag.RowsAffected() != 1 || !variant.Sanitized {
					return fault.New("state_conflict")
				}
			} else if variant.BlobID != asset.BlobID || variant.Bytes != asset.Bytes || variant.SHA256 != asset.SHA256 {
				return fault.New("state_conflict")
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.physical_variants(id,asset_id,generation,manifest_id,blob_id,role,mime,bytes,sha256,
                width,height,duration_ms,metadata_sanitized) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,nullif($10,0),nullif($11,0),nullif($12,0),$13)`,
				variant.ID,
				asset.ID,
				asset.Generation,
				manifest,
				variant.BlobID,
				variant.Role,
				variant.Mime,
				variant.Bytes,
				variant.SHA256,
				variant.Width,
				variant.Height,
				variant.DurationMS,
				variant.Sanitized,
			); err != nil {
				return err
			}
		}
		if err = settleQuota(ctx, tx, asset.OwnerID, asset.ID, asset.UploadID); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='READY',manifest_id=$2,metadata=$3,processing_recipe=$4,
            failure_code=NULL,revision=revision+1,updated_at=now() WHERE id=$1`,
			asset.ID,
			manifest,
			data,
			recipe,
		); err != nil {
			return err
		}
		if err = retireSupersededVariants(ctx, tx, asset, manifest, s.Epoch); err != nil {
			return err
		}
		return enqueueResult(ctx, tx, asset.ID)
	})
}
func (s *Store) FailMedia(ctx context.Context, job jobs.Job, code string, verified bool) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		asset, err := lockMedia(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if asset.State != "VERIFYING" && asset.State != "PROCESSING" {
			return fault.New("state_conflict")
		}
		if err = settleQuota(ctx, tx, asset.OwnerID, asset.ID, asset.UploadID); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='FAILED',failure_code=$2,original_available=$3,
            revision=revision+1,updated_at=now() WHERE id=$1`,
			asset.ID,
			code,
			verified,
		); err != nil {
			return err
		}
		if err = retireFailedVariants(ctx, tx, asset, s.Epoch); err != nil {
			return err
		}
		return enqueueResult(ctx, tx, asset.ID)
	})
}
