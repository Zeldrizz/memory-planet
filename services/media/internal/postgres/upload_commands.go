package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func lockUpload(
	ctx context.Context,
	tx pgx.Tx,
	status identity.AccountStatus,
	proof wire.Access,
	epoch string,
) (processing.Upload, error) {
	if proof.Archive != nil {
		return lockImportUpload(ctx, tx, status, proof, epoch)
	}
	if !upload.Active(status, proof.Fence.OwnerID) || status.Generation != proof.Fence.OwnerGeneration ||
		proof.Fence.RecoveryEpoch != epoch {
		return processing.Upload{}, fault.New("state_conflict")
	}
	if err := lockAccount(ctx, tx, status); err != nil {
		return processing.Upload{}, err
	}
	u, err := scanUpload(tx.QueryRow(
		ctx,
		`SELECT `+uploadColumns+uploadJoins+`WHERE u.id=$1 AND u.owner_id=$2
        AND a.id=$3 AND a.memory_id=$4 AND a.recovery_epoch=$5 AND a.owner_generation=$6
 AND (NOT $7 OR (a.generation=$8 AND a.state NOT IN ('PURGING','PURGED','CANCELLED'))) FOR UPDATE OF a,u`,
		proof.Fence.UploadID,
		status.ID,
		proof.Fence.AssetID,
		proof.Fence.MemoryID,
		epoch,
		status.Generation,
		proof.Mutable,
		proof.Fence.AssetGeneration,
	))
	return u, err
}

func (s *Store) ReadUpload(
	ctx context.Context,
	status identity.AccountStatus,
	proof wire.Access,
) (processing.Upload, error) {
	var out processing.Upload
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = lockUpload(ctx, tx, status, proof, s.Epoch)
		if err != nil {
			return err
		}
		return readParts(ctx, tx, &out)
	})
	return out, err
}

func (s *Store) DeclareParts(
	ctx context.Context,
	status identity.AccountStatus,
	proof wire.Access,
	parts []blob.Part,
) (processing.Upload, error) {
	var out processing.Upload
	if !proof.Mutable || len(parts) < 1 || len(parts) > 20 {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = lockUpload(ctx, tx, status, proof, s.Epoch)
		if err != nil {
			return err
		}
		if out.State != "UPLOADING" {
			return fault.New("state_conflict")
		}
		if !time.Now().Before(out.ExpiresAt) {
			return fault.New("operation_expired")
		}
		seen := map[int32]bool{}
		for _, part := range parts {
			if err = out.ValidatePart(part); err != nil {
				return err
			}
			if seen[part.Number] {
				return fault.New("invalid_request")
			}
			seen[part.Number] = true
			var hash string
			err = tx.QueryRow(ctx, `INSERT INTO app.upload_parts(upload_id,part_number,expected_bytes,expected_sha256)
                VALUES($1,$2,$3,$4) ON CONFLICT(upload_id,part_number) DO UPDATE SET upload_id=EXCLUDED.upload_id
                RETURNING expected_sha256`, out.ID, part.Number, part.Bytes, part.SHA256).
				Scan(&hash)
			if err != nil {
				return err
			}
			if hash != part.SHA256 {
				return fault.New("state_conflict")
			}
		}
		return nil
	})
	return out, err
}

func (s *Store) CompleteUpload(
	ctx context.Context,
	status identity.AccountStatus,
	proof wire.Access,
	input processing.Completion,
) (processing.Upload, error) {
	var out processing.Upload
	if !proof.Mutable || !upload.ValidHash(input.SHA256) {
		return out, fault.New("invalid_request")
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return out, err
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		var err error
		out, err = lockUpload(ctx, tx, status, proof, s.Epoch)
		if err != nil {
			return err
		}
		repeated, err := uploadCommand(ctx, tx, status.ID, out.ID, "complete", input.IdempotencyKey, raw)
		if err != nil {
			return err
		}
		if repeated {
			return readParts(ctx, tx, &out)
		}
		if out.State == "FINALIZING" || out.State == "STORED" {
			var old string
			if err = tx.QueryRow(ctx, `SELECT finalize_manifest_hash FROM app.upload_sessions WHERE id=$1`, out.ID).
				Scan(&old); err != nil {
				return err
			}
			if old != digest {
				return fault.New("state_conflict")
			}
			return readParts(ctx, tx, &out)
		}
		if out.State != "UPLOADING" || len(input.Parts) != out.PartCount {
			return fault.New("state_conflict")
		}
		if !time.Now().Before(out.ExpiresAt) {
			return fault.New("operation_expired")
		}
		if out.SHA256 != "" && out.SHA256 != input.SHA256 {
			return fault.New("state_conflict")
		}
		for i, part := range input.Parts {
			if err = out.ValidatePart(part); err != nil {
				return err
			}
			if part.Number != int32(i+1) || part.ETag == "" || len(part.ETag) > 200 {
				return fault.New("invalid_request")
			}
			var expected string
			if err = tx.QueryRow(ctx, `SELECT expected_sha256 FROM app.upload_parts WHERE upload_id=$1 AND part_number=$2`, out.ID, part.Number).
				Scan(&expected); err != nil {
				return err
			}
			if part.SHA256 != expected {
				return fault.New("state_conflict")
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.upload_parts SET reported_etag=$3 WHERE upload_id=$1 AND part_number=$2`,
				out.ID,
				part.Number,
				part.ETag,
			); err != nil {
				return err
			}
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.upload_sessions SET state='FINALIZING',expected_sha256=$2,finalize_manifest_hash=$3,
            updated_at=now() WHERE id=$1`,
			out.ID,
			input.SHA256,
			digest,
		); err != nil {
			return err
		}
		aggregateType := "upload"
		if out.Purpose == "IMPORT" {
			aggregateType = "archive_upload"
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key)
            VALUES($1,'UPLOAD_COMPLETE',$5,$2,$3,$4)`,
			out.OwnerID,
			out.ID,
			out.Generation,
			"upload-complete:"+out.ID,
			aggregateType,
		); err != nil {
			return err
		}
		out.State = "FINALIZING"
		out.SHA256 = input.SHA256
		out.Parts = input.Parts
		return nil
	})
	return out, err
}
