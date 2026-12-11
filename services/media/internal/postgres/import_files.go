package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (s *Store) lockImportedFile(
	ctx context.Context,
	tx pgx.Tx,
	in uploads.Preparation,
	status identity.AccountStatus,
) (processing.Upload, error) {
	var out processing.Upload
	if in.Import == nil {
		return out, fault.New("invalid_request")
	}
	if err := upload.ValidatePreparation(in, s.Epoch, uploads.MaxBytes); err != nil {
		return out, err
	}
	if err := lockActiveArchive(ctx, tx, in.Import.Workflow, status); err != nil {
		return out, err
	}
	var assigned string
	if err := tx.QueryRow(ctx, `SELECT upload_id::text FROM app.import_budget_files WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`, in.Import.ID, in.Import.ItemKey, in.Import.FileKey).
		Scan(&assigned); err != nil {
		return out, err
	}
	if assigned != in.Fence.UploadID {
		return out, fault.New("state_conflict")
	}
	out, err := scanUpload(
		tx.QueryRow(
			ctx,
			`SELECT `+uploadColumns+uploadJoins+` WHERE u.id=$1 AND u.owner_id=$2
  AND a.generation=$3 AND a.memory_generation=$4 AND a.owner_generation=$5 AND a.recovery_epoch=$6
  AND a.state NOT IN('PURGING','PURGED','CANCELLED','FAILED') AND u.state IN('FINALIZING','STORED') FOR UPDATE OF a,u,b`,
			in.Fence.UploadID,
			in.Fence.OwnerID,
			in.Fence.AssetGeneration,
			in.Fence.MemoryGeneration,
			in.Fence.OwnerGeneration,
			s.Epoch,
		),
	)
	if err != nil {
		return out, err
	}
	var hash []byte
	if err = tx.QueryRow(ctx, `SELECT preparation_hash FROM app.upload_sessions WHERE id=$1`, out.ID).
		Scan(&hash); err != nil {
		return out, err
	}
	expected := upload.Digest(in)
	if !bytes.Equal(hash, expected[:]) {
		return out, fault.New("state_conflict")
	}
	return out, nil
}

func (s *Store) BeginImportFileWrite(
	ctx context.Context,
	in uploads.Preparation,
	attempt string,
	size int64,
	status identity.AccountStatus,
) (archiveio.FileWrite, error) {
	out := archiveio.FileWrite{Preparation: in}
	if !upload.ValidID(attempt) {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		current, err := s.lockImportedFile(ctx, tx, in, status)
		if err != nil {
			return err
		}
		if size != current.Bytes {
			return fault.New("invalid_request")
		}
		out.Workflow = in.Import.Workflow
		out.ID = attempt
		out.Key = current.Key
		out.Output.ID = current.BlobID
		out.Output.Bytes = current.Bytes
		out.Output.SHA256 = current.SHA256
		if current.State == "STORED" {
			out.Output.Ready = true
			return nil
		}
		var blobID, workflowID string
		var generation int64
		err = tx.QueryRow(ctx, `SELECT blob_id::text,workflow_id::text,generation FROM app.import_file_writes WHERE id=$1`, attempt).
			Scan(&blobID, &workflowID, &generation)
		if err == nil {
			if blobID != current.BlobID || workflowID != out.Workflow.ID ||
				generation != out.Workflow.Generation {
				return fault.New("idempotency_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var interrupted bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.import_file_writes
			WHERE blob_id=$1 AND recovery_epoch<>$2 AND state<>'SETTLED' AND not_before>clock_timestamp())`,
			current.BlobID, s.Epoch).Scan(&interrupted); err != nil {
			return err
		}
		if interrupted {
			return fault.New("dependency_unavailable")
		}
		var active int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_file_writes WHERE blob_id=$1
   AND state='IN_FLIGHT' AND not_before>clock_timestamp()`, current.BlobID).Scan(&active); err != nil {
			return err
		}
		if active >= 2 {
			return fault.New("dependency_unavailable")
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.import_file_writes(id,workflow_id,upload_id,blob_id,owner_id,generation,recovery_epoch,not_before)
   VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp()+interval '35 minutes')`,
			attempt,
			out.Workflow.ID,
			current.ID,
			current.BlobID,
			current.OwnerID,
			out.Workflow.Generation,
			s.Epoch,
		)
		out.Allowed = err == nil
		return err
	})
	return out, err
}
func (s *Store) FinishImportFileWrite(ctx context.Context, w archiveio.FileWrite, settled bool) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockArchiveWriteBinding(ctx, tx, w.Write, s.Epoch, &w); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.import_file_writes SET state=CASE WHEN $4 THEN 'SETTLED' ELSE 'UNCERTAIN' END
   WHERE id=$1 AND blob_id=$2 AND recovery_epoch=$3 AND state='IN_FLIGHT'`,
			w.ID,
			w.Output.ID,
			s.Epoch,
			settled,
		)
		return err
	})
}

func (s *Store) PublishImportFile(
	ctx context.Context,
	w archiveio.FileWrite,
	status identity.AccountStatus,
) (archiveio.FileReceipt, error) {
	out := archiveio.FileReceipt{UploadID: w.Preparation.Fence.UploadID, AssetID: w.Preparation.Fence.AssetID}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		u, err := s.lockImportedFile(ctx, tx, w.Preparation, status)
		if err != nil {
			return err
		}
		if u.BlobID != w.Output.ID || u.Bytes != w.Output.Bytes || u.SHA256 != w.Output.SHA256 {
			return fault.New("state_conflict")
		}
		var receipt string
		if err = tx.QueryRow(ctx, `SELECT id::text FROM app.import_file_writes WHERE id=$1 AND workflow_id=$2
   AND blob_id=$3 AND generation=$4 AND recovery_epoch=$5`, w.ID, w.Workflow.ID, u.BlobID, w.Workflow.Generation, s.Epoch).Scan(&receipt); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.import_file_writes SET state='SETTLED' WHERE id=$1`,
			w.ID,
		); err != nil {
			return err
		}
		return markUploadStored(ctx, tx, u)
	})
	out.Stored = err == nil
	return out, err
}
