package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func (s *Store) PrepareImportSource(
	ctx context.Context,
	q wire.ImportSourceRequest,
	status identity.AccountStatus,
) (processing.Upload, error) {
	var out processing.Upload
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	if q.Kind != "IMPORT" || !upload.ValidID(q.UploadID) {
		return out, fault.New("invalid_request")
	}
	in := uploads.Input{Filename: q.Filename, Bytes: q.Bytes, MIME: q.MIME, SHA256: q.SHA256}
	if err := upload.Validate(&in, archiveio.MaxBytes); err != nil {
		return out, err
	}
	// Canonicalize before the immutable preparation hash is stored.
	q.Filename = in.Filename
	q.MIME = in.MIME
	raw, err := json.Marshal(q)
	if err != nil {
		return out, err
	}
	hash := sha256.Sum256(raw)
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, q.Workflow, status); err != nil {
			return err
		}
		var old []byte
		err := tx.QueryRow(ctx, `SELECT preparation_hash FROM app.upload_sessions WHERE id=$1`, q.UploadID).
			Scan(&old)
		if err == nil {
			if !bytes.Equal(old, hash[:]) {
				return fault.New("idempotency_conflict")
			}
			out, err = readImportUpload(ctx, tx, q.OwnerID, q.UploadID, false)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var capacity int64
		if err = tx.QueryRow(ctx, `SELECT reserved_bytes FROM app.archive_workflows WHERE id=$1`, q.ID).
			Scan(&capacity); err != nil {
			return err
		}
		if capacity < q.Bytes {
			return fault.New("archive_capacity_exceeded")
		}
		blobID := uuid.NewSHA1(uuid.MustParse(q.ID), []byte("import-source")).String()
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,recovery_epoch,archive_workflow_id)
            VALUES($1,$2,'IMPORT',$3,$4,$5,$6)`,
			blobID,
			q.OwnerID,
			"imports/"+q.OwnerID+"/"+blobID,
			q.Bytes,
			s.Epoch,
			q.ID,
		); err != nil {
			return err
		}
		const partSize int64 = 8 << 20
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.upload_sessions(id,owner_id,archive_workflow_id,blob_id,preparation,preparation_hash,
            expected_bytes,expected_sha256,reservation_bytes,part_size,part_count,filename)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,0,$9,$10,$11)`,
			q.UploadID,
			q.OwnerID,
			q.ID,
			blobID,
			raw,
			hash[:],
			q.Bytes,
			q.SHA256,
			partSize,
			(q.Bytes+partSize-1)/partSize,
			q.Filename,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key)
            VALUES($1,'UPLOAD_INIT','archive_upload',$2,$3)`, q.OwnerID, q.UploadID, "upload-init:"+q.UploadID); err != nil {
			return err
		}
		out, err = readImportUpload(ctx, tx, q.OwnerID, q.UploadID, false)
		return err
	})
	return out, err
}

func readImportUpload(
	ctx context.Context,
	db Database,
	owner, id string,
	locking bool,
) (processing.Upload, error) {
	out := processing.Upload{Purpose: "IMPORT", Parts: []blob.Part{}}
	var w wire.Workflow
	sql := `SELECT u.id::text,u.owner_id::text,u.blob_id::text,b.object_key,coalesce(u.storage_id,''),
        u.state,u.expected_bytes,u.expected_sha256,u.part_size,u.part_count,u.expires_at,u.generation,u.filename,
        a.id::text,a.owner_id::text,a.kind,a.generation,a.owner_generation,a.recovery_epoch::text
        FROM app.upload_sessions u JOIN app.blob_objects b ON b.id=u.blob_id
        JOIN app.archive_workflows a ON a.id=u.archive_workflow_id
        WHERE u.owner_id=$1 AND u.id=$2`
	if locking {
		sql += " FOR UPDATE OF u,b"
	}
	err := db.QueryRow(ctx, sql, owner, id).Scan(&out.ID, &out.OwnerID, &out.BlobID, &out.Key, &out.StorageID,
		&out.State, &out.Bytes, &out.SHA256, &out.PartSize, &out.PartCount, &out.ExpiresAt, &out.Generation, &out.Filename,
		&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch)
	if err != nil {
		return out, err
	}
	out.ImportID = w.ID
	out.Archive = &w
	out.Reservation = out.Bytes
	return out, nil
}

// ImportWorkflow classifies only this authenticated owner's upload. It does
// not grant access; the caller must fetch the current canonical Archives proof.
func (s *Store) ImportWorkflow(ctx context.Context, owner, id string) (*wire.Workflow, error) {
	var workflowID *string
	err := s.Pool.QueryRow(ctx, `SELECT archive_workflow_id::text FROM app.upload_sessions WHERE id=$1 AND owner_id=$2`, id, owner).
		Scan(&workflowID)
	if err != nil {
		return nil, Translate(err)
	}
	if workflowID == nil {
		return nil, nil
	}
	out, err := readImportUpload(ctx, s.Pool, owner, id, false)
	return out.Archive, Translate(err)
}

func lockImportUpload(
	ctx context.Context,
	tx pgx.Tx,
	status identity.AccountStatus,
	proof uploads.Access,
	epoch string,
) (processing.Upload, error) {
	if proof.Archive == nil || proof.Archive.Kind != "IMPORT" || proof.Archive.OwnerID != status.ID ||
		proof.Archive.RecoveryEpoch != epoch {
		return processing.Upload{}, fault.New("state_conflict")
	}
	if proof.Mutable {
		if err := lockActiveArchive(ctx, tx, *proof.Archive, status); err != nil {
			return processing.Upload{}, err
		}
	} else {
		if err := lockArchiveOwner(ctx, tx, *proof.Archive, status, false); err != nil {
			return processing.Upload{}, err
		}
		current, err := archiveReservation(ctx, tx, proof.Archive.ID)
		if err != nil {
			return processing.Upload{}, err
		}
		if current.Workflow != *proof.Archive {
			return processing.Upload{}, fault.New("state_conflict")
		}
	}
	out, err := readImportUpload(ctx, tx, status.ID, proof.Fence.UploadID, true)
	if err != nil {
		return out, err
	}
	if out.Archive == nil || *out.Archive != *proof.Archive {
		return out, fault.New("state_conflict")
	}
	if proof.Mutable &&
		(out.State == "ABORTING" || out.State == "ABORTED" || out.State == "REJECTED" || out.State == "EXPIRED") {
		return out, fault.New("state_conflict")
	}
	return out, nil
}

func (s *Store) ImportSourceUpload(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (processing.Upload, error) {
	var out processing.Upload
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockArchiveOwner(ctx, tx, w, status, false); err != nil {
			return err
		}
		var id string
		if err := tx.QueryRow(ctx, `SELECT id::text FROM app.upload_sessions WHERE archive_workflow_id=$1 AND owner_id=$2`, w.ID, w.OwnerID).
			Scan(&id); err != nil {
			return err
		}
		var err error
		out, err = lockImportUpload(
			ctx,
			tx,
			status,
			uploads.Access{Archive: &w, Fence: attachments.Fence{UploadID: id}},
			s.Epoch,
		)
		if err != nil {
			return err
		}
		return readParts(ctx, tx, &out)
	})
	return out, err
}

func (s *Store) ImportSourceContent(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (processing.Content, error) {
	var out processing.Content
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, w, status); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT b.object_key,u.filename,b.actual_bytes,b.sha256
            FROM app.upload_sessions u JOIN app.blob_objects b ON b.id=u.blob_id
            WHERE u.archive_workflow_id=$1 AND u.owner_id=$2 AND u.state='STORED' AND b.state='AVAILABLE'
            AND b.health='HEALTHY' AND b.recovery_epoch=$3`, w.ID, w.OwnerID, s.Epoch).
			Scan(&out.Key, &out.Filename, &out.Bytes, &out.SHA256)
	})
	out.Mime = "application/zip"
	out.Attachment = true
	return out, err
}
