package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func (s *Store) AllocateArchiveOutput(
	ctx context.Context,
	q wire.OutputRequest,
	status identity.AccountStatus,
) (wire.Output, error) {
	var out wire.Output
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	if q.Kind != "EXPORT" || q.Bytes < 1 || q.Bytes > archiveio.MaxBytes || !processing.ValidHash(q.SHA256) {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, q.Workflow, status); err != nil {
			return err
		}
		var capacity int64
		if err := tx.QueryRow(ctx, `SELECT reserved_bytes FROM app.archive_workflows WHERE id=$1`, q.ID).
			Scan(&capacity); err != nil {
			return err
		}
		if q.Bytes > capacity {
			return fault.New("archive_capacity_exceeded")
		}
		parent, _ := uuid.Parse(q.ID)
		out.ID = uuid.NewSHA1(parent, []byte("export-result")).String()
		var state string
		err := tx.QueryRow(ctx, `SELECT expected_bytes,sha256,state FROM app.blob_objects WHERE id=$1 FOR UPDATE`, out.ID).
			Scan(&out.Bytes, &out.SHA256, &state)
		if err == nil {
			if out.Bytes != q.Bytes || out.SHA256 != q.SHA256 {
				return fault.New("idempotency_conflict")
			}
			if state != "RESERVED" && state != "AVAILABLE" {
				return fault.New("state_conflict")
			}
			out.Ready = state == "AVAILABLE"
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out.Bytes = q.Bytes
		out.SHA256 = q.SHA256
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,sha256,mime,recovery_epoch,archive_workflow_id)
            VALUES($1,$2,'EXPORT',$3,$4,$5,'application/zip',$6,$7)`,
			out.ID,
			q.OwnerID,
			"exports/"+q.OwnerID+"/"+out.ID,
			q.Bytes,
			q.SHA256,
			s.Epoch,
			q.ID,
		)
		return err
	})
	return out, err
}

func (s *Store) BeginArchiveWrite(
	ctx context.Context,
	w wire.Workflow,
	id string,
	size int64,
	status identity.AccountStatus,
) (archiveio.Write, error) {
	out := archiveio.Write{Workflow: w}
	if err := archiveio.Validate(w, s.Epoch); err != nil {
		return out, err
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, w, status); err != nil {
			return err
		}
		var state string
		if err := tx.QueryRow(ctx, `SELECT id::text,expected_bytes,sha256,object_key,state FROM app.blob_objects
            WHERE id=$1 AND archive_workflow_id=$2 AND purpose='EXPORT' FOR UPDATE`, id, w.ID).
			Scan(&out.Output.ID, &out.Output.Bytes, &out.Output.SHA256, &out.Key, &state); err != nil {
			return err
		}
		if size != out.Output.Bytes {
			return fault.New("invalid_request")
		}
		if state == "AVAILABLE" {
			out.Output.Ready = true
			return nil
		}
		if state != "RESERVED" {
			return fault.New("state_conflict")
		}
		out.ID = uuid.NewString()
		tag, err := tx.Exec(
			ctx,
			`INSERT INTO app.archive_writes(id,workflow_id,blob_id,owner_id,recovery_epoch,generation,not_before)
            VALUES($1,$2,$3,$4,$5,$6,clock_timestamp()+interval '35 minutes') ON CONFLICT(blob_id) DO NOTHING`,
			out.ID,
			w.ID,
			id,
			w.OwnerID,
			s.Epoch,
			w.Generation,
		)
		if err != nil {
			return err
		}
		out.Allowed = tag.RowsAffected() == 1
		if !out.Allowed {
			if err = tx.QueryRow(ctx, `SELECT id::text FROM app.archive_writes WHERE blob_id=$1`, id).
				Scan(&out.ID); err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}
func (s *Store) FinishArchiveWrite(ctx context.Context, w archiveio.Write, settled bool) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockArchiveWriteBinding(ctx, tx, w, s.Epoch, nil); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.archive_writes SET state=CASE WHEN $3 THEN 'SETTLED' ELSE 'UNCERTAIN' END
            WHERE id=$1 AND blob_id=$2 AND recovery_epoch=$4 AND state='IN_FLIGHT'`,
			w.ID,
			w.Output.ID,
			settled,
			s.Epoch,
		)
		return err
	})
}

func (s *Store) PublishArchiveOutput(
	ctx context.Context,
	w archiveio.Write,
	status identity.AccountStatus,
) (wire.Output, error) {
	out := w.Output
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, w.Workflow, status); err != nil {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='AVAILABLE',actual_bytes=expected_bytes,health='HEALTHY'
            WHERE id=$1 AND archive_workflow_id=$2 AND state IN('RESERVED','AVAILABLE') AND sha256=$3 AND expected_bytes=$4
                AND recovery_epoch=$5 AND EXISTS(SELECT 1 FROM app.archive_writes aw WHERE aw.id=$6 AND aw.blob_id=$1
                    AND aw.workflow_id=$2 AND aw.generation=$7)`,
			out.ID,
			w.Workflow.ID,
			out.SHA256,
			out.Bytes,
			s.Epoch,
			w.ID,
			w.Workflow.Generation,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		_, err = tx.Exec(ctx, `UPDATE app.archive_writes SET state='SETTLED' WHERE id=$1`, w.ID)
		out.Ready = err == nil
		return err
	})
	return out, err
}

func (s *Store) ArchiveDownload(
	ctx context.Context,
	w wire.Workflow,
	id string,
	status identity.AccountStatus,
) (processing.Content, error) {
	var out processing.Content
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockArchiveOwner(ctx, tx, w, status, false); err != nil {
			return err
		}
		receipt, err := archiveReservation(ctx, tx, w.ID)
		if err != nil {
			return err
		}
		if receipt.Workflow != w || receipt.Released ||
			(receipt.State != "ACTIVE" && receipt.State != "RETAINED") {
			return fault.New("resource_not_found")
		}
		if err = tx.QueryRow(ctx, `SELECT object_key,actual_bytes,sha256,mime FROM app.blob_objects
            WHERE id=$1 AND archive_workflow_id=$2 AND owner_id=$3 AND purpose='EXPORT' AND state='AVAILABLE'
                AND health='HEALTHY' AND actual_bytes=expected_bytes AND recovery_epoch=$4 FOR SHARE`, id, w.ID, w.OwnerID, s.Epoch).
			Scan(&out.Key, &out.Bytes, &out.SHA256, &out.Mime); err != nil {
			return err
		}
		out.Filename = "Memory-Planet-" + w.ID + ".zip"
		out.Attachment = true
		return nil
	})
	return out, err
}

func (s *Store) ArchiveGarbage(ctx context.Context, w wire.Workflow) ([]string, error) {
	ids := []string{}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		current, err := archiveReservation(ctx, tx, w.ID)
		if err != nil {
			return err
		}
		if current.Workflow != w || current.State != "CLOSED" || w.RecoveryEpoch != s.Epoch {
			return fault.New("state_conflict")
		}
		rows, err := tx.Query(
			ctx,
			`SELECT id::text FROM app.blob_objects WHERE archive_workflow_id=$1 AND state IN('RETIRED','DELETE_CLAIMED') ORDER BY id LIMIT 16`,
			w.ID,
		)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	return ids, err
}
