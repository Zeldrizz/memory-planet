package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/recovery"
)

func importBudgetHash(q archives.ImportBudgetRequest) string {
	raw, _ := json.Marshal(q)
	return privacy.HexHash(raw)
}

// Restored requests may use a new epoch only after an explicit, owner-verified
// adoption. The original admission hash stays immutable across all restores.
func importBudgetHashMatches(
	ctx context.Context,
	tx pgx.Tx,
	q archives.ImportBudgetRequest,
	previous []byte,
) (bool, error) {
	expected := importBudgetHash(q)
	historical := hex.EncodeToString(previous)
	if historical == expected {
		return true, nil
	}
	var admission string
	err := tx.QueryRow(ctx, `SELECT admission_epoch::text FROM app.legacy_import_budget_epochs
		WHERE workflow_id=$1 AND item_key=$2 AND destination_epoch=$3`, q.ID, q.ItemKey, q.RecoveryEpoch).Scan(&admission)
	if err == nil {
		original := q
		original.RecoveryEpoch = admission
		return historical == importBudgetHash(original), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	var c wire.ImportBudgetCheckpoint
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_import_budgets WHERE workflow_id=$1 AND item_key=$2
 AND destination_epoch=$3 AND activated`, q.ID, q.ItemKey, q.RecoveryEpoch).
		Scan(&c)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	destination := c.Workflow
	destination.RecoveryEpoch = c.Stamp.Epoch
	return c.Present && destination == q.Workflow && c.ItemKey == q.ItemKey &&
		c.HistoricalSHA256 == historical && c.DestinationSHA256 == expected, nil
}

func InspectRestoredImportBudget(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportBudgetInspection,
) (wire.ImportBudgetCheckpoint, error) {
	q := i.Request
	out := wire.ImportBudgetCheckpoint{
		Stamp:            i.Stamp,
		Workflow:         q.Workflow,
		ItemKey:          q.ItemKey,
		InspectionSHA256: i.Digest(),
		Files:            []string{},
	}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if stamp != i.Stamp || archiveio.Validate(q.Workflow, q.RecoveryEpoch) != nil {
		return out, errors.New("invalid import budget recovery binding")
	}
	total, err := archiveio.ValidateBudget(q)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	own, err := archiveReservation(ctx, tx, q.ID)
	if err != nil {
		return out, err
	}
	if own.Workflow != q.Workflow || own.Released || (own.State != "ACTIVE" && own.State != "RETAINED") {
		return out, errors.New("import budget workflow mismatch")
	}
	var previous []byte
	var owner string
	var reserved, remaining int64
	var closed bool
	err = tx.QueryRow(ctx, `SELECT owner_id::text,request_hash,reserved_bytes,remaining_bytes,closed FROM app.import_item_budgets
 WHERE workflow_id=$1 AND item_key=$2 FOR UPDATE`, q.ID, q.ItemKey).
		Scan(&owner, &previous, &reserved, &remaining, &closed)
	out.Present = err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if out.Present {
		valid, err := importBudgetHashMatches(ctx, tx, q, previous)
		if err != nil {
			return out, err
		}
		if !valid || closed || owner != q.OwnerID || reserved != total || remaining < 0 ||
			remaining > reserved {
			return out, errors.New("import budget admission changed")
		}
		out.HistoricalSHA256 = hex.EncodeToString(previous)
		out.RemainingBefore = remaining
	}
	var count int
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_budget_files WHERE workflow_id=$1 AND item_key=$2`, q.ID, q.ItemKey).
		Scan(&count); err != nil {
		return out, err
	}
	if (out.Present && count != len(q.Files)) || (!out.Present && count != 0) {
		return out, errors.New("import budget file set changed")
	}
	var unassigned int64
	for _, file := range q.Files {
		var c wire.ImportFileContinuation
		if err = tx.QueryRow(ctx, `SELECT record FROM app.import_file_continuations WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3 AND file_key=$4`, stamp.RestoreID, q.ID, q.ItemKey, file.Key).
			Scan(&c); err != nil {
			return out, err
		}
		if c.Stamp != stamp || c.Workflow != q.Workflow || c.ItemKey != q.ItemKey || c.FileKey != file.Key {
			return out, errors.New("import file continuation binding mismatch")
		}
		if !out.Present && c.Outcome != "UNSEEN" {
			return out, errors.New("import effects have no budget")
		}
		if out.Present {
			var input uploads.Input
			var cost int64
			var assigned *string
			if err = tx.QueryRow(ctx, `SELECT input,reservation_bytes,upload_id::text FROM app.import_budget_files
 WHERE workflow_id=$1 AND item_key=$2 AND file_key=$3`, q.ID, q.ItemKey, file.Key).
				Scan(&input, &cost, &assigned); err != nil {
				return out, err
			}
			if input != archiveio.FileInput(file) || cost != upload.Reservation(input) ||
				(assigned != nil && *assigned != c.OriginalUploadID) {
				return out, errors.New("import budget file changed")
			}
			if assigned == nil {
				unassigned += cost
			}
		}
		out.Files = append(out.Files, file.Key)
	}
	if remaining > unassigned {
		return out, errors.New("import budget exceeds unassigned files")
	}
	destination := q
	destination.RecoveryEpoch = stamp.Epoch
	out.DestinationSHA256 = importBudgetHash(destination)
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_budgets(restore_id,workflow_id,item_key,destination_epoch,record)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(restore_id,workflow_id,item_key) DO UPDATE SET record=excluded.record
 WHERE app.restore_import_budgets.record=excluded.record`,
		stamp.RestoreID,
		q.ID,
		q.ItemKey,
		stamp.Epoch,
		out,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return out, errors.New("import budget checkpoint changed")
	}
	return out, err
}
