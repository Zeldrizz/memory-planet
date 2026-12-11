package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

const uploadColumns = `u.id::text,u.owner_id::text,a.memory_id::text,a.id::text,u.blob_id::text,b.object_key,
    coalesce(u.storage_id,''),u.state,u.expected_bytes,u.expected_sha256,u.reservation_bytes,
    u.part_size,u.part_count,u.expires_at,u.generation,a.memory_generation,a.kind,a.filename`
const uploadJoins = ` FROM app.upload_sessions u JOIN app.physical_assets a ON a.id=u.asset_id AND a.owner_id=u.owner_id AND a.upload_id=u.id
    JOIN app.blob_objects b ON b.id=u.blob_id AND b.owner_id=u.owner_id AND b.asset_id=a.id
      AND b.id=a.original_blob_id AND b.recovery_epoch=a.recovery_epoch
    JOIN app.storage_accounts q ON q.owner_id=u.owner_id `

func scanUpload(row pgx.Row) (processing.Upload, error) {
	out := processing.Upload{Purpose: "MEDIA", Parts: []blob.Part{}}
	err := row.Scan(
		&out.ID,
		&out.OwnerID,
		&out.MemoryID,
		&out.AssetID,
		&out.BlobID,
		&out.Key,
		&out.StorageID,
		&out.State,
		&out.Bytes,
		&out.SHA256,
		&out.Reservation,
		&out.PartSize,
		&out.PartCount,
		&out.ExpiresAt,
		&out.Generation,
		&out.MemoryGeneration,
		&out.Kind,
		&out.Filename,
	)
	return out, err
}
func readParts(ctx context.Context, db Database, u *processing.Upload) error {
	rows, err := db.Query(ctx, `SELECT part_number,expected_bytes,expected_sha256,reported_etag
        FROM app.upload_parts WHERE upload_id=$1 ORDER BY part_number`, u.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var part blob.Part
		if err = rows.Scan(&part.Number, &part.Bytes, &part.SHA256, &part.ETag); err != nil {
			return err
		}
		u.Parts = append(u.Parts, part)
	}
	return rows.Err()
}

// Upload is a worker-local read, never a public authorization decision.
func (s *Store) Upload(ctx context.Context, owner, id string) (processing.Upload, error) {
	out, err := scanUpload(
		s.Pool.QueryRow(ctx, `SELECT `+uploadColumns+uploadJoins+`WHERE u.id=$1 AND u.owner_id=$2
        AND NOT q.tombstoned AND q.generation=a.owner_generation AND a.recovery_epoch=$3
        AND a.state NOT IN ('PURGING','PURGED','CANCELLED')`, id, owner, s.Epoch),
	)
	if errors.Is(err, pgx.ErrNoRows) {
		out, err = readImportUpload(ctx, s.Pool, owner, id, false)
		if err == nil {
			var allowed bool
			err = s.Pool.QueryRow(ctx, `SELECT NOT q.tombstoned AND q.generation=a.owner_generation
                AND a.state='ACTIVE' AND a.recovery_epoch=$2 FROM app.archive_workflows a
                JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1`, out.ImportID, s.Epoch).Scan(&allowed)
			if err == nil && !allowed {
				err = fault.New("state_conflict")
			}
		}
	}
	if err == nil {
		err = readParts(ctx, s.Pool, &out)
	}
	return out, Translate(err)
}
func (s *Store) UploadForCleanup(ctx context.Context, owner, id string) (processing.Upload, error) {
	out, err := scanUpload(s.Pool.QueryRow(ctx, `SELECT `+uploadColumns+uploadJoins+
		`WHERE u.id=$1 AND u.owner_id=$2 AND a.recovery_epoch=$3`, id, owner, s.Epoch))
	return out, Translate(err)
}
func jobFence(ctx context.Context, tx pgx.Tx, job jobs.Job) error {
	var valid bool
	if err := tx.QueryRow(ctx, `SELECT state='RUNNING' AND lease_token=$2 AND aggregate_generation=$3
        AND lease_until>clock_timestamp() FROM app.jobs WHERE id=$1 FOR UPDATE`, job.ID, job.LeaseToken, job.Generation).
		Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fault.New("state_conflict")
	}
	return nil
}
func lockUploadWork(ctx context.Context, tx pgx.Tx, job jobs.Job, epoch string) (processing.Upload, error) {
	var tombstoned bool
	if err := tx.QueryRow(ctx, `SELECT tombstoned FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, job.OwnerID).
		Scan(&tombstoned); err != nil {
		return processing.Upload{}, err
	}
	if tombstoned {
		return processing.Upload{}, fault.New("state_conflict")
	}
	if job.AggregateType == "archive_upload" {
		u, err := readImportUpload(ctx, tx, job.OwnerID, job.AggregateID, false)
		if err != nil {
			return u, err
		}
		current, err := archiveReservation(ctx, tx, u.ImportID)
		if err != nil {
			return u, err
		}
		var ownerGeneration int64
		if err = tx.QueryRow(ctx, `SELECT generation FROM app.storage_accounts WHERE owner_id=$1`, job.OwnerID).
			Scan(&ownerGeneration); err != nil {
			return u, err
		}
		if current.State != "ACTIVE" || current.RecoveryEpoch != epoch ||
			current.OwnerGeneration != ownerGeneration ||
			current.Workflow != *u.Archive ||
			u.Generation != job.Generation ||
			!time.Now().Before(u.ExpiresAt) {
			return u, fault.New("state_conflict")
		}
		u, err = readImportUpload(ctx, tx, job.OwnerID, job.AggregateID, true)
		if err != nil {
			return u, err
		}
		return u, jobFence(ctx, tx, job)
	}
	u, err := scanUpload(
		tx.QueryRow(ctx, `SELECT `+uploadColumns+uploadJoins+` WHERE u.id=$1 AND u.owner_id=$2
        AND a.recovery_epoch=$3 AND q.generation=a.owner_generation AND a.state NOT IN ('PURGING','PURGED','CANCELLED')
        FOR UPDATE OF a,u,b`, job.AggregateID, job.OwnerID, epoch),
	)
	if err != nil {
		return u, err
	}
	if u.Generation != job.Generation {
		return u, fault.New("state_conflict")
	}
	return u, jobFence(ctx, tx, job)
}
func (s *Store) UploadInitialized(ctx context.Context, job jobs.Job, storageID string) error {
	if storageID == "" || len(storageID) > 4096 {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		u, err := lockUploadWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if u.State != "INITIALIZING" {
			if u.StorageID == storageID &&
				(u.State == "UPLOADING" || u.State == "FINALIZING" || u.State == "STORED") {
				return nil
			}
			return fault.New("state_conflict")
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.upload_sessions SET state='UPLOADING',storage_id=$2,updated_at=now() WHERE id=$1`,
			u.ID,
			storageID,
		)
		return err
	})
}
func (s *Store) UploadStored(ctx context.Context, job jobs.Job) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		u, err := lockUploadWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		return markUploadStored(ctx, tx, u)
	})
}

func markUploadStored(ctx context.Context, tx pgx.Tx, u processing.Upload) error {
	var err error
	if u.State == "STORED" {
		return nil
	}
	if u.State != "FINALIZING" {
		return fault.New("state_conflict")
	}
	var imported bool
	if err = tx.QueryRow(ctx, `UPDATE app.upload_sessions SET state='STORED',updated_at=now()
		WHERE id=$1 RETURNING preparation ? 'import'`, u.ID).Scan(&imported); err != nil {
		return err
	}
	// Recording the original's size does not grant access. The codec
	// verifies its hash before making the object available.
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.blob_objects SET actual_bytes=$2 WHERE id=$1`,
		u.BlobID,
		u.Bytes,
	); err != nil {
		return err
	}
	if u.Purpose == "IMPORT" {
		// The transfer worker verified the entire source checksum first.
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='AVAILABLE',sha256=$2,mime='application/zip'
                WHERE id=$1 AND state='RESERVED'`,
			u.BlobID,
			u.SHA256,
		); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.upload_sessions SET reservation_settled=true WHERE id=$1`, u.ID)
		return err
	}
	// An archive item's existing budget also covers derivative writes.
	// An ordinary upload reserves only the original.
	if !imported {
		if err = settleQuota(ctx, tx, u.OwnerID, u.AssetID, u.ID); err != nil {
			return err
		}
	}
	var generation int64
	if err = tx.QueryRow(ctx, `UPDATE app.physical_assets SET state='VERIFYING',revision=revision+1,updated_at=now()
            WHERE id=$1 RETURNING generation`, u.AssetID).
		Scan(&generation); err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key)
            VALUES($1,$2,'asset',$3,$4,$5) ON CONFLICT(dedupe_key) DO NOTHING`,
		u.OwnerID,
		"MEDIA_"+u.Kind,
		u.AssetID,
		generation,
		"media-process:"+u.ID,
	)
	if err != nil {
		return err
	}
	return enqueueResult(ctx, tx, u.AssetID)
}

func (s *Store) RejectUpload(ctx context.Context, job jobs.Job, code string) error {
	if code != "multipart_manifest_mismatch" && code != "uploaded_size_mismatch" &&
		code != "uploaded_checksum_mismatch" {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		u, err := lockUploadWork(ctx, tx, job, s.Epoch)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.upload_sessions SET state='REJECTED',updated_at=now() WHERE id=$1`,
			u.ID,
		); err != nil {
			return err
		}
		if u.Purpose == "IMPORT" {
			return nil
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='FAILED',failure_code=$2,revision=revision+1,
            updated_at=now() WHERE id=$1`,
			u.AssetID,
			code,
		); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
            VALUES($1,'ASSET_RESULT','asset',$2,$3,2147483647) ON CONFLICT(dedupe_key) DO NOTHING`,
			u.OwnerID,
			u.AssetID,
			"rejected-upload:"+u.ID,
		)
		return err
	})
}
