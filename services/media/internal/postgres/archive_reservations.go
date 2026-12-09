package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// Capacity -> account -> workflow -> pin -> blob is the archive lock order.
// Proof acquisition and every network operation happen before/after this tx.
func lockArchiveOwner(
	ctx context.Context,
	tx pgx.Tx,
	w wire.Workflow,
	status identity.AccountStatus,
	closing bool,
) error {
	if status.ID != w.OwnerID || status.Version < 1 || status.Generation < w.OwnerGeneration {
		return fault.New("state_conflict")
	}
	if !closing {
		if !upload.Active(status, w.OwnerID) || status.Generation != w.OwnerGeneration {
			return fault.New("state_conflict")
		}
		return lockAccount(ctx, tx, status)
	}
	var generation int64
	if err := tx.QueryRow(ctx, `SELECT generation FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, w.OwnerID).
		Scan(&generation); err != nil {
		return err
	}
	if generation > status.Generation {
		return fault.New("state_conflict")
	}
	return nil
}

func archiveReservation(ctx context.Context, tx pgx.Tx, id string) (wire.Reservation, error) {
	var out wire.Reservation
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,kind,generation,owner_generation,recovery_epoch::text,
        reserved_bytes,state,released FROM app.archive_workflows WHERE id=$1 FOR UPDATE`, id).
		Scan(&out.ID, &out.OwnerID, &out.Kind, &out.Generation, &out.OwnerGeneration, &out.RecoveryEpoch, &out.Bytes, &out.State, &out.Released)
	return out, err
}
func sameArchive(a, b wire.Workflow) bool {
	return a.ID == b.ID && a.OwnerID == b.OwnerID && a.Kind == b.Kind &&
		a.OwnerGeneration == b.OwnerGeneration &&
		a.RecoveryEpoch == b.RecoveryEpoch
}

func (s *Store) ReserveArchive(
	ctx context.Context,
	q wire.ReservationRequest,
	status identity.AccountStatus,
) (wire.Reservation, error) {
	var out wire.Reservation
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	if q.Bytes < 1 || q.Bytes > archiveio.MaxBytes {
		return out, fault.New("payload_too_large")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var ownerLimit, totalLimit int64
		var activeLimit int
		if err := tx.QueryRow(ctx, `SELECT owner_temporary_bytes,deployment_temporary_bytes,owner_active_operations
            FROM app.archive_capacity WHERE singleton FOR UPDATE`).
			Scan(&ownerLimit, &totalLimit, &activeLimit); err != nil {
			return err
		}
		if closed, err := archiveAbsence(ctx, tx, q.Workflow, false); err != nil || closed {
			if err != nil {
				return err
			}
			return fault.New("state_conflict")
		}
		if err := lockArchiveOwner(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		current, err := archiveReservation(ctx, tx, q.ID)
		if err == nil {
			if !sameArchive(current.Workflow, q.Workflow) || current.Generation != q.Generation ||
				current.State != "ACTIVE" {
				return fault.New("state_conflict")
			}
			var requested int64
			if err = tx.QueryRow(ctx, `SELECT requested_bytes FROM app.archive_workflows WHERE id=$1`, q.ID).
				Scan(&requested); err != nil {
				return err
			}
			if requested != q.Bytes {
				return fault.New("idempotency_conflict")
			}
			out = current
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var own, total int64
		var active int
		if err = tx.QueryRow(ctx, `SELECT coalesce(sum(reserved_bytes) FILTER(WHERE owner_id=$1),0),
            coalesce(sum(reserved_bytes),0),count(*) FILTER(WHERE owner_id=$1 AND state='ACTIVE')
            FROM app.archive_workflows WHERE NOT released`, q.OwnerID).Scan(&own, &total, &active); err != nil {
			return err
		}
		if q.Bytes > ownerLimit-own || q.Bytes > totalLimit-total || active >= activeLimit {
			return fault.New("archive_capacity_exceeded")
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.archive_workflows(id,owner_id,kind,generation,owner_generation,recovery_epoch,state,requested_bytes,reserved_bytes)
            VALUES($1,$2,$3,$4,$5,$6,'ACTIVE',$7,$7)`,
			q.ID,
			q.OwnerID,
			q.Kind,
			q.Generation,
			q.OwnerGeneration,
			s.Epoch,
			q.Bytes,
		); err != nil {
			return err
		}
		if err = archiveUsageChanged(ctx, tx, q.OwnerID); err != nil {
			return err
		}
		out, err = archiveReservation(ctx, tx, q.ID)
		return err
	})
	return out, err
}

func archiveUsageChanged(ctx context.Context, tx pgx.Tx, owner string) error {
	_, err := tx.Exec(
		ctx,
		`UPDATE app.storage_accounts SET usage_revision=usage_revision+1,updated_at=now() WHERE owner_id=$1`,
		owner,
	)
	return err
}

// RetainArchive seals creation and releases input pins in bounded batches. Its
// reserved bytes remain occupied until the result is physically removed.
func (s *Store) RetainArchive(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (wire.CloseReceipt, error) {
	return s.finishArchive(ctx, w, status, false)
}

func (s *Store) CloseArchive(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (wire.CloseReceipt, error) {
	return s.finishArchive(ctx, w, status, true)
}

func (s *Store) finishArchive(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
	closing bool,
) (wire.CloseReceipt, error) {
	out := wire.CloseReceipt{Workflow: w}
	if err := archiveio.Validate(w, s.Epoch); err != nil {
		return out, err
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`SELECT singleton FROM app.archive_capacity WHERE singleton FOR UPDATE`,
		); err != nil {
			return err
		}
		if closed, err := archiveAbsence(ctx, tx, w, closing); err != nil || closed {
			if err != nil {
				return err
			}
			out.Closed, out.Complete = true, true
			return nil
		}
		if err := lockArchiveOwner(ctx, tx, w, status, closing); err != nil {
			if !closing || !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if err := recordArchiveAbsence(ctx, tx, w); err != nil {
				return err
			}
			out.Closed, out.Complete = true, true
			return nil
		}
		current, err := archiveReservation(ctx, tx, w.ID)
		if errors.Is(err, pgx.ErrNoRows) && closing {
			_, err = tx.Exec(
				ctx,
				`INSERT INTO app.archive_workflows(id,owner_id,kind,generation,owner_generation,recovery_epoch,state,released)
                VALUES($1,$2,$3,$4,$5,$6,'CLOSED',true)`,
				w.ID,
				w.OwnerID,
				w.Kind,
				w.Generation,
				w.OwnerGeneration,
				s.Epoch,
			)
			out.Closed = true
			out.Complete = true
			return err
		}
		if err != nil {
			return err
		}
		if !sameArchive(current.Workflow, w) || current.Generation > w.Generation ||
			(!closing && current.Generation != w.Generation) {
			return fault.New("state_conflict")
		}
		if !closing && current.State == "CLOSED" {
			return fault.New("state_conflict")
		}
		state := "RETAINED"
		if closing {
			state = "CLOSED"
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.archive_workflows SET state=$2,generation=$3,updated_at=now() WHERE id=$1`,
			w.ID,
			state,
			w.Generation,
		); err != nil {
			return err
		}
		if err = releaseArchivePins(ctx, tx, w.ID); err != nil {
			return err
		}
		var pins, objects bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.archive_source_pins WHERE workflow_id=$1),
            EXISTS(SELECT 1 FROM app.blob_objects WHERE archive_workflow_id=$1 AND state<>'DELETED')`, w.ID).Scan(&pins, &objects); err != nil {
			return err
		}
		if closing && w.Kind == "IMPORT" {
			if err = closeImportBudgets(ctx, tx, w.OwnerID, &w.ID); err != nil {
				return err
			}
			if upload.Active(status, w.OwnerID) {
				if err = cancelImportedUploads(ctx, tx, w.OwnerID, w.ID); err != nil {
					return err
				}
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.upload_sessions SET state='ABORTING',generation=generation+1,updated_at=now()
                WHERE archive_workflow_id=$1 AND state NOT IN('ABORTING','ABORTED')`,
				w.ID,
			); err != nil {
				return err
			}
			if !objects {
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.upload_sessions SET state='ABORTED',reservation_settled=true,
                    storage_id=NULL,preparation='{}',filename='',updated_at=now() WHERE archive_workflow_id=$1`,
					w.ID,
				); err != nil {
					return err
				}
			}
		}
		if closing && objects {
			if _, err = tx.Exec(ctx, `UPDATE app.blob_objects SET state='RETIRED',retirement_id=$1
                WHERE id IN(SELECT id FROM app.blob_objects WHERE archive_workflow_id=$1
                    AND state IN('RESERVED','AVAILABLE') ORDER BY id LIMIT 100 FOR UPDATE)`, w.ID); err != nil {
				return err
			}
		}
		if closing && !pins && !objects && !current.Released {
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.archive_workflows SET released=true,reserved_bytes=0 WHERE id=$1`,
				w.ID,
			); err != nil {
				return err
			}
			if err = archiveUsageChanged(ctx, tx, w.OwnerID); err != nil {
				return err
			}
		}
		out.Closed = closing
		out.Complete = !pins && (!closing || !objects)
		if closing && w.Kind == "IMPORT" {
			var pending bool
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.import_item_budgets WHERE workflow_id=$1 AND NOT closed)
             OR EXISTS(SELECT 1 FROM app.import_budget_files WHERE workflow_id=$1 AND input<>'{}'::jsonb)
             OR EXISTS(SELECT 1 FROM app.import_budget_files f JOIN app.upload_sessions u ON u.id=f.upload_id
              WHERE f.workflow_id=$1 AND u.state<>'STORED' AND NOT u.reservation_settled)`, w.ID).
				Scan(&pending); err != nil {
				return err
			}
			out.Complete = out.Complete && !pending
		}

		return nil
	})
	return out, err
}
func releaseArchivePins(ctx context.Context, tx pgx.Tx, id string) error {
	rows, err := tx.Query(
		ctx,
		`SELECT pin_id::text FROM app.archive_source_pins WHERE workflow_id=$1 ORDER BY pin_id LIMIT 100 FOR UPDATE`,
		id,
	)
	if err != nil {
		return err
	}
	pins, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(pins) == 0 {
		return err
	}
	if _, err = tx.Exec(
		ctx,
		`DELETE FROM app.blob_pins WHERE workflow_id=ANY($1::uuid[])`,
		pins,
	); err != nil {
		return err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.pin_workflows SET state='RELEASED',released_at=coalesce(released_at,now()) WHERE id=ANY($1::uuid[])`,
		pins,
	); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM app.archive_source_pins WHERE pin_id=ANY($1::uuid[])`, pins)
	return err
}
