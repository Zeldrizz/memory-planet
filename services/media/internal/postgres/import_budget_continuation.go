package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
)

// A lost transfer releases its old upload reservation during restore. Retrying
// it has to pass today's quota before any new memory or object is created.
func replenishRestoredImportBudget(
	ctx context.Context,
	tx pgx.Tx,
	q wire.ImportBudgetRequest,
	out *wire.ImportBudgetReceipt,
) error {
	var adopted bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_import_budgets WHERE workflow_id=$1 AND item_key=$2 AND destination_epoch=$3 AND activated)`, q.ID, q.ItemKey, q.RecoveryEpoch).
		Scan(&adopted); err != nil {
		return err
	}
	if !adopted {
		return nil
	}
	var needed int64
	if err := tx.QueryRow(ctx, `SELECT coalesce(sum(f.reservation_bytes),0) FROM app.import_budget_files f
 LEFT JOIN app.import_file_continuations c ON c.workflow_id=f.workflow_id AND c.item_key=f.item_key AND c.file_key=f.file_key
 AND c.destination_epoch=$3 AND c.activated
 WHERE f.workflow_id=$1 AND f.item_key=$2 AND f.upload_id IS NULL
 AND coalesce(c.record->>'outcome','')<>'REMOVED'`, q.ID, q.ItemKey, q.RecoveryEpoch).Scan(&needed); err != nil {
		return err
	}
	delta := needed - out.Remaining
	if delta < 0 {
		return fault.New("state_conflict")
	}
	if delta == 0 {
		return nil
	}
	tag, err := tx.Exec(
		ctx,
		`UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes+$2,version=version+1,updated_at=now()
 WHERE owner_id=$1 AND committed_bytes+reserved_bytes+$2<=limit_bytes`,
		q.OwnerID,
		delta,
	)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fault.New("quota_exceeded")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.import_item_budgets SET remaining_bytes=$3 WHERE workflow_id=$1 AND item_key=$2`,
		q.ID,
		q.ItemKey,
		needed,
	); err != nil {
		return err
	}
	out.Remaining = needed
	return nil
}
