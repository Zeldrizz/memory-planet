package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func (s *Store) BeginImport(
	ctx context.Context,
	c workflow.Command,
	in uploads.Input,
	status identity.AccountStatus,
) (workflow.Record, error) {
	var out workflow.Record
	if err := workflow.ValidateImportInput(&in); err != nil {
		return out, err
	}
	if c.OwnerID != status.ID || !workflow.ValidID(status.ID) || len(c.Key) < 1 || len(c.Key) > 128 ||
		len(c.Hash) != 32 {
		return out, fault.New("invalid_request")
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return out, err
	}
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		var id string
		var previous []byte
		err := tx.QueryRow(ctx, `SELECT workflow_id::text,request_hash FROM app.request_receipts WHERE owner_id=$1 AND scope='import' AND key=$2`, status.ID, c.Key).
			Scan(&id, &previous)
		if err == nil {
			if !bytes.Equal(previous, c.Hash) {
				return fault.New("idempotency_conflict")
			}
			out, err = readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var pending int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.workflows WHERE owner_id=$1 AND NOT admitted AND NOT closed`, status.ID).
			Scan(&pending); err != nil {
			return err
		}
		if pending >= 2 {
			return fault.New("archive_capacity_exceeded")
		}
		id = uuid.NewString()
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.workflows(id,owner_id,kind,owner_generation,recovery_epoch,state,phase,reservation_bytes)
            VALUES($1,$2,'IMPORT',$3,$4,'UPLOADING','IMPORT_RESERVE',$5)`,
			id,
			status.ID,
			status.Generation,
			s.Epoch,
			in.Bytes,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.import_sources(workflow_id,upload_id,input) VALUES($1,$2,$3)`,
			id,
			uuid.NewString(),
			raw,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.request_receipts(owner_id,scope,key,request_hash,workflow_id) VALUES($1,'import',$2,$3,$4)`,
			status.ID,
			c.Key,
			c.Hash,
			id,
		); err != nil {
			return err
		}
		out, err = readWorkflow(ctx, tx, workflow.Reference{OwnerID: status.ID, ID: id})
		return err
	})
	return out, err
}
func (s *Store) ImportPreparation(ctx context.Context, j workflow.Lease) (wire.ImportSourceRequest, error) {
	out := wire.ImportSourceRequest{Workflow: j.Workflow}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		var raw []byte
		if err := tx.QueryRow(ctx, `SELECT upload_id::text,input FROM app.import_sources WHERE workflow_id=$1`, j.ID).
			Scan(&out.UploadID, &raw); err != nil {
			return err
		}
		var in uploads.Input
		if err := json.Unmarshal(raw, &in); err != nil {
			return err
		}
		out.Filename = in.Filename
		out.Bytes = in.Bytes
		out.MIME = in.MIME
		out.SHA256 = in.SHA256
		return nil
	})
	return out, err
}
func (s *Store) ImportReserved(ctx context.Context, j workflow.Lease, receipt wire.Reservation) error {
	if j.Phase != "IMPORT_RESERVE" || receipt.Workflow != j.Workflow || receipt.State != "ACTIVE" ||
		receipt.Released ||
		receipt.Bytes != j.ReservationBytes {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET phase='IMPORT_UPLOAD',lease_token=NULL,lease_until=NULL,attempts=0,updated_at=now() WHERE id=$1`,
			j.ID,
		)
		return err
	})
}
func (s *Store) ImportPrepared(ctx context.Context, j workflow.Lease, upload uploads.Public) error {
	if j.Phase != "IMPORT_UPLOAD" || upload.Purpose != "IMPORT" || upload.ImportID != j.ID ||
		upload.Bytes != j.ReservationBytes {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.workflows SET admitted=true,phase='IMPORT_WAIT',lease_token=NULL,lease_until=NULL,attempts=0,updated_at=now()
            WHERE id=$1 AND EXISTS(SELECT 1 FROM app.import_sources WHERE workflow_id=$1 AND upload_id=$2)`,
			j.ID,
			upload.ID,
		)
		if err == nil && tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		if err != nil {
			return err
		}
		return audit(ctx, tx, j.OwnerID, "import.created", "import", j.ID, 1)
	})
}
func (s *Store) ImportUploaded(ctx context.Context, j workflow.Lease, upload uploads.Public) error {
	if j.Phase != "IMPORT_WAIT" || upload.Purpose != "IMPORT" || upload.ImportID != j.ID ||
		upload.State != "STORED" ||
		len(upload.SHA256) != 64 ||
		upload.Bytes != j.ReservationBytes {
		return fault.New("state_conflict")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := s.lockLease(ctx, tx, j); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE app.import_sources SET verified_bytes=$3,verified_sha256=$4
            WHERE workflow_id=$1 AND upload_id=$2`, j.ID, upload.ID, upload.Bytes, upload.SHA256)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		_, err = tx.Exec(
			ctx,
			`UPDATE app.workflows SET state='VALIDATING',phase='IMPORT_VALIDATE',version=version+1,
            lease_token=NULL,lease_until=NULL,attempts=0,updated_at=now() WHERE id=$1`,
			j.ID,
		)
		return err
	})
}

func (s *Store) ImportStatus(
	ctx context.Context,
	status identity.AccountStatus,
	id string,
) (json.RawMessage, error) {
	var out json.RawMessage
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockOwner(ctx, tx, status); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT `+importStatusColumns+`
            FROM app.workflows w JOIN app.import_sources s ON s.workflow_id=w.id
            WHERE w.id=$1 AND w.owner_id=$2 AND w.kind='IMPORT' AND w.admitted`, id, status.ID).Scan(&out)
	})
	return out, err
}
