package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (s *Store) PrepareUpload(
	ctx context.Context,
	input wire.Preparation,
	status identity.AccountStatus,
) (wire.Prepared, error) {
	var result wire.Prepared
	if err := upload.ValidatePreparation(input, s.Epoch, wire.MaxBytes); err != nil {
		return result, err
	}
	if !upload.Active(status, input.Fence.OwnerID) || status.Generation != input.Fence.OwnerGeneration {
		return result, fault.New("state_conflict")
	}
	hash := upload.Digest(input)
	encoded, err := json.Marshal(input)
	if err != nil {
		return result, err
	}
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		if input.Import != nil {
			if err := lockActiveArchive(ctx, tx, input.Import.Workflow, status); err != nil {
				return err
			}
		}
		var previous []byte
		var state string
		err := tx.QueryRow(ctx, `SELECT preparation_hash,state FROM app.upload_sessions WHERE id=$1`,
			input.Fence.UploadID).Scan(&previous, &state)
		if err == nil {
			if !bytes.Equal(hash[:], previous) {
				return fault.New("idempotency_conflict")
			}
			if state == "ABORTING" || state == "ABORTED" || state == "EXPIRED" || state == "REJECTED" {
				return fault.New("state_conflict")
			}
			result = wire.Prepared{Fence: input.Fence, RequestHash: input.RequestHash}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var cancelled bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.attachment_actions
            WHERE asset_id=$1 AND action->>'kind' IN ('DETACH','CANCEL_UPLOAD')
                AND (action->'fence'->>'asset_generation')::bigint >= $2
                AND state <> 'OBSOLETE')`, input.Fence.AssetID, input.Fence.AssetGeneration).Scan(&cancelled); err != nil {
			return err
		}
		if cancelled {
			return fault.New("state_conflict")
		}
		var active int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.upload_sessions WHERE owner_id=$1
            AND state IN ('INITIALIZING','UPLOADING','FINALIZING')`, status.ID).Scan(&active); err != nil {
			return err
		}
		if active >= 20 {
			return fault.New("rate_limited")
		}
		// Hold the original at admission. The codec reserves measured derivatives
		// before writing them; a guessed conversion budget must not reject a file
		// that fits. Imports retain the budget already admitted for the whole item.
		reservation := input.Input.Bytes
		if input.Import != nil {
			reservation = upload.Reservation(input.Input)
			if err = consumeImportBudget(ctx, tx, input); err != nil {
				return err
			}
		} else {
			changed, err := tx.Exec(ctx, `UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes+$2,
                version=version+1,updated_at=now() WHERE owner_id=$1 AND committed_bytes+reserved_bytes+$2<=limit_bytes`, status.ID, reservation)
			if err != nil {
				return err
			}
			if changed.RowsAffected() != 1 {
				return fault.New("quota_exceeded")
			}
		}
		blobID := uuid.NewString()
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,recovery_epoch)
            VALUES($1,$2,'ORIGINAL',$3,$4,$5)`,
			blobID,
			status.ID,
			"originals/"+status.ID+"/"+blobID,
			input.Input.Bytes,
			s.Epoch,
		); err != nil {
			return err
		}
		f := input.Fence
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,
            memory_generation,generation,recovery_epoch,kind,filename,original_blob_id)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
			f.AssetID,
			f.OwnerID,
			f.MemoryID,
			f.UploadID,
			f.OwnerGeneration,
			f.MemoryGeneration,
			f.AssetGeneration,
			f.RecoveryEpoch,
			input.Kind,
			input.Input.Filename,
			blobID,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET asset_id=$2 WHERE id=$1`,
			blobID,
			f.AssetID,
		); err != nil {
			return err
		}
		initialState := "INITIALIZING"
		if input.Import != nil {
			initialState = "FINALIZING"
		}
		const partSize = wire.PartSize
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.upload_sessions(id,owner_id,asset_id,blob_id,preparation,
            preparation_hash,expected_bytes,expected_sha256,reservation_bytes,part_size,part_count,state)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
			f.UploadID,
			f.OwnerID,
			f.AssetID,
			blobID,
			encoded,
			hash[:],
			input.Input.Bytes,
			input.Input.SHA256,
			reservation,
			partSize,
			(input.Input.Bytes+partSize-1)/partSize,
			initialState,
		); err != nil {
			return err
		}
		if input.Import == nil {
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key)
            VALUES($1,'UPLOAD_INIT','upload',$2,$3)`,
				f.OwnerID,
				f.UploadID,
				"upload-init:"+f.UploadID,
			); err != nil {
				return err
			}
		}
		result = wire.Prepared{Fence: f, RequestHash: input.RequestHash}
		return nil
	})
	return result, err
}

func (s *Store) PreparedUpload(
	ctx context.Context,
	id, owner string,
	status identity.AccountStatus,
) (wire.Public, error) {
	var out wire.Public
	if !upload.Active(status, owner) {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		var ownerGeneration int64
		var epoch string
		err := tx.QueryRow(ctx, `SELECT u.id::text,a.id::text,a.memory_id::text,u.state,u.expected_bytes,
            u.expected_sha256,u.reservation_bytes,u.part_size,u.part_count,u.expires_at,a.kind,a.filename,
            a.owner_generation,a.recovery_epoch::text FROM app.upload_sessions u JOIN app.physical_assets a
            ON a.id=u.asset_id WHERE u.id=$1 AND u.owner_id=$2`, id, owner).Scan(&out.ID, &out.AssetID, &out.MemoryID,
			&out.State, &out.Bytes, &out.SHA256, &out.Reservation, &out.PartSize, &out.PartCount, &out.ExpiresAt,
			&out.Kind, &out.Filename, &ownerGeneration, &epoch)
		if err != nil {
			return err
		}
		if ownerGeneration != status.Generation || epoch != s.Epoch {
			return fault.New("resource_not_found")
		}
		out.Purpose = "MEDIA"
		out.Parts = []wire.Part{}
		rows, err := tx.Query(ctx, `SELECT part_number,expected_bytes,expected_sha256,reported_etag
            FROM app.upload_parts WHERE upload_id=$1 ORDER BY part_number`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var part wire.Part
			if err := rows.Scan(&part.Number, &part.Bytes, &part.SHA256, &part.ETag); err != nil {
				return err
			}
			out.Parts = append(out.Parts, part)
		}
		return rows.Err()
	})
	return out, err
}
