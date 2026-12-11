package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

// A close releases unassigned capacity, never bytes still present in the target.
// Physical absence is certified separately before temporary capacity is released.
func CloseRestoredArchive(
	ctx context.Context,
	tx pgx.Tx,
	c wire.ArchiveClosure,
) (wire.ArchiveClosureReceipt, error) {
	out := wire.ArchiveClosureReceipt{Closure: c, Owner: "media"}
	repeat, err := restorearchives.Check(ctx, tx, c)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, c.Stamp); err != nil {
		return out, err
	}
	var copied bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_storage WHERE restore_id=$1 AND journal_digest=$2
 AND transfers_reconciled_at IS NOT NULL)`, c.Stamp.RestoreID, c.Stamp.JournalDigest).
		Scan(&copied); err != nil {
		return out, err
	}
	if !copied {
		return out, errors.New("archive cleanup requires restored physical ledger")
	}
	w := c.Workflow
	var invalid bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.blob_objects WHERE archive_workflow_id=$1 AND
 (owner_id<>$2 OR recovery_epoch<>$3)) OR EXISTS(SELECT 1 FROM app.archive_source_pins s
 JOIN app.pin_workflows p ON p.id=s.pin_id JOIN app.blob_objects b ON b.id=s.blob_id
 WHERE s.workflow_id=$1 AND (p.owner_id<>$2 OR p.caller<>'archives' OR b.owner_id<>$2))`, w.ID, w.OwnerID, c.Stamp.Epoch).Scan(&invalid); err != nil {
		return out, err
	}
	if invalid {
		return out, errors.New("archive cleanup crosses owner or destination epoch")
	}
	own, err := archiveReservation(ctx, tx, w.ID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err == nil &&
		(own.OwnerID != w.OwnerID || own.Kind != w.Kind || own.OwnerGeneration != w.OwnerGeneration || own.Generation > w.Generation ||
			(own.RecoveryEpoch != w.RecoveryEpoch && !(repeat && own.RecoveryEpoch == c.Stamp.Epoch))) {
		return out, errors.New("physical archive closure authority mismatch")
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.archive_workflows(id,owner_id,kind,generation,owner_generation,recovery_epoch,state,released)
 VALUES($1,$2,$3,$4,$5,$6,'CLOSED',true) ON CONFLICT(id) DO UPDATE SET state='CLOSED',generation=excluded.generation,
 recovery_epoch=excluded.recovery_epoch,updated_at=now()`,
		w.ID,
		w.OwnerID,
		w.Kind,
		w.Generation,
		w.OwnerGeneration,
		c.Stamp.Epoch,
	)
	if err != nil {
		return out, err
	}
	if err = releaseArchivePins(ctx, tx, w.ID); err != nil {
		return out, err
	}
	if w.Kind == "IMPORT" {
		if err = closeImportBudgets(ctx, tx, w.OwnerID, &w.ID); err != nil {
			return out, err
		}
		// Restored ordinary imported assets already passed attachment agreement.
		// Closing the ZIP workflow cannot delete those user-owned memories/files.
		_, err = tx.Exec(
			ctx,
			`UPDATE app.upload_sessions SET state='ABORTED',storage_id=NULL,reservation_settled=true,
 preparation='{}',filename='',updated_at=now() WHERE archive_workflow_id=$1`,
			w.ID,
		)
		if err != nil {
			return out, err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE app.blob_objects SET state='RETIRED',retirement_id=$1 WHERE id IN
 (SELECT id FROM app.blob_objects WHERE archive_workflow_id=$1 AND state IN ('AVAILABLE','RESERVED') ORDER BY id LIMIT 100)`, w.ID)
	if err != nil {
		return out, err
	}
	err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.archive_source_pins WHERE workflow_id=$1)
 AND NOT EXISTS(SELECT 1 FROM app.blob_objects WHERE archive_workflow_id=$1 AND state<>'DELETED')
 AND NOT EXISTS(SELECT 1 FROM app.import_item_budgets WHERE workflow_id=$1 AND NOT closed)
 AND NOT EXISTS(SELECT 1 FROM app.import_budget_files WHERE workflow_id=$1 AND input<>'{}'::jsonb)`, w.ID).Scan(&out.Complete)
	if err != nil {
		return out, err
	}
	if out.Complete {
		result, err := tx.Exec(
			ctx,
			`UPDATE app.archive_workflows SET released=true,reserved_bytes=0 WHERE id=$1 AND NOT released`,
			w.ID,
		)
		if err != nil {
			return out, err
		}
		if result.RowsAffected() > 0 {
			if err = archiveUsageChanged(ctx, tx, w.OwnerID); err != nil {
				return out, err
			}
		}
	}
	return out, restorearchives.Save(ctx, tx, c, out.Complete)
}
