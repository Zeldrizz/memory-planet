package postgres

import (
	"context"
	"encoding/hex"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// AdoptRestoredImportBudget returns interrupted assignments to an unassigned
// state. It never restores spent reservations by bypassing the current limit.
func AdoptRestoredImportBudget(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportBudgetInspection,
) (wire.ImportBudgetCheckpoint, error) {
	var out wire.ImportBudgetCheckpoint
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if stamp != i.Stamp {
		return out, errors.New("import budget restore changed")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	var activated bool
	err = tx.QueryRow(ctx, `SELECT record,activated FROM app.restore_import_budgets WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3 FOR UPDATE`, stamp.RestoreID, i.Request.ID, i.Request.ItemKey).
		Scan(&out, &activated)
	if errors.Is(err, pgx.ErrNoRows) {
		out, err = InspectRestoredImportBudget(ctx, tx, i)
	}
	if err != nil {
		return out, err
	}
	if out.Stamp != stamp || out.Workflow != i.Request.Workflow || out.ItemKey != i.Request.ItemKey ||
		out.InspectionSHA256 != i.Digest() {
		return out, errors.New("import budget checkpoint mismatch")
	}
	if !activated {
		current, err := InspectRestoredImportBudget(ctx, tx, i)
		if err != nil {
			return out, err
		}
		if !reflect.DeepEqual(current, out) {
			return out, errors.New("import budget changed before adoption")
		}
	}
	var released int64
	for _, key := range out.Files {
		var c wire.ImportFileContinuation
		var active bool
		if err = tx.QueryRow(ctx, `SELECT record,activated FROM app.import_file_continuations WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3 AND file_key=$4 FOR UPDATE`, stamp.RestoreID, out.Workflow.ID, out.ItemKey, key).
			Scan(&c, &active); err != nil {
			return out, err
		}
		if c.Stamp != stamp || c.Workflow != out.Workflow || c.ItemKey != out.ItemKey || c.FileKey != key ||
			active != activated {
			return out, errors.New("import continuation adoption mismatch")
		}
		if out.Present {
			var assigned *string
			var cost int64
			if err = tx.QueryRow(ctx, `SELECT upload_id::text,reservation_bytes FROM app.import_budget_files WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3 FOR UPDATE`, out.Workflow.ID, out.ItemKey, key).
				Scan(&assigned, &cost); err != nil {
				return out, err
			}
			if c.Outcome == "REMOVED" && assigned == nil {
				released += cost
			}
			if activated {
				if c.Outcome == "INTERRUPTED" && assigned != nil {
					return out, errors.New("restored import file already has a new writer")
				}
				if assigned != nil && *assigned != c.OriginalUploadID {
					return out, errors.New("restored import assignment changed")
				}
			} else if c.Outcome == "INTERRUPTED" && assigned != nil {
				if *assigned != c.OriginalUploadID {
					return out, errors.New("interrupted import assignment changed")
				}
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.import_budget_files SET upload_id=NULL WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`,
					out.Workflow.ID,
					out.ItemKey,
					key,
				); err != nil {
					return out, err
				}
			}
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.import_file_continuations SET activated=true WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3 AND file_key=$4`,
			stamp.RestoreID,
			out.Workflow.ID,
			out.ItemKey,
			key,
		); err != nil {
			return out, err
		}
	}
	if released > out.RemainingBefore {
		return out, errors.New("removed import reservation exceeds remaining budget")
	}
	if out.Present {
		var previous []byte
		var remaining int64
		var closed bool
		if err = tx.QueryRow(ctx, `SELECT request_hash,remaining_bytes,closed FROM app.import_item_budgets WHERE workflow_id=$1 AND item_key=$2 FOR UPDATE`, out.Workflow.ID, out.ItemKey).
			Scan(&previous, &remaining, &closed); err != nil {
			return out, err
		}
		expected := out.RemainingBefore
		if activated {
			expected -= released
		}
		if closed || remaining != expected || hex.EncodeToString(previous) != out.HistoricalSHA256 {
			return out, errors.New("restored import admission changed")
		}
		if !activated && released > 0 {
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.import_item_budgets SET remaining_bytes=remaining_bytes-$3 WHERE workflow_id=$1 AND item_key=$2`,
				out.Workflow.ID,
				out.ItemKey,
				released,
			); err != nil {
				return out, err
			}
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes-$2,version=version+1,updated_at=now() WHERE owner_id=$1`,
				out.Workflow.OwnerID,
				released,
			); err != nil {
				return out, err
			}
		}
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.restore_import_budgets SET activated=true WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3`,
		stamp.RestoreID,
		out.Workflow.ID,
		out.ItemKey,
	)
	return out, err
}
