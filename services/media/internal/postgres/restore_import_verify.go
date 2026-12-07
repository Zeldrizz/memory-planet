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
	"memoryplanet/media/internal/upload"
)

func verifyContinuedImportBudgets(
	ctx context.Context,
	tx pgx.Tx,
	stamp wire.Stamp,
	w archives.Workflow,
) error {
	rows, err := tx.Query(
		ctx,
		`SELECT record FROM app.restore_import_budgets WHERE restore_id=$1 AND workflow_id=$2 AND activated ORDER BY item_key`,
		stamp.RestoreID,
		w.ID,
	)
	if err != nil {
		return err
	}
	checkpoints, err := pgx.CollectRows(rows, pgx.RowTo[wire.ImportBudgetCheckpoint])
	if err != nil {
		return err
	}
	for _, c := range checkpoints {
		var owner string
		var hash []byte
		var remaining, reserved int64
		var closed bool
		err = tx.QueryRow(ctx, `SELECT owner_id::text,request_hash,remaining_bytes,reserved_bytes,closed FROM app.import_item_budgets WHERE workflow_id=$1 AND item_key=$2`, w.ID, c.ItemKey).
			Scan(&owner, &hash, &remaining, &reserved, &closed)
		if !c.Present {
			if !errors.Is(err, pgx.ErrNoRows) {
				return errors.New("unseen import budget now exists")
			}
			continue
		}
		if err != nil {
			return err
		}
		if owner != w.OwnerID || closed || hex.EncodeToString(hash) != c.HistoricalSHA256 {
			return errors.New("import budget admission changed after adoption")
		}
		var count int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM app.import_budget_files WHERE workflow_id=$1 AND item_key=$2`, w.ID, c.ItemKey).
			Scan(&count); err != nil {
			return err
		}
		if count != len(c.Files) {
			return errors.New("import budget file set changed after adoption")
		}
		var total, released int64
		for _, key := range c.Files {
			var input uploads.Input
			var assigned *string
			var cost int64
			var route wire.ImportFileContinuation
			if err = tx.QueryRow(ctx, `SELECT f.input,f.upload_id::text,f.reservation_bytes,r.record FROM app.import_budget_files f
 JOIN app.import_file_continuations r ON r.restore_id=$1 AND r.workflow_id=f.workflow_id AND r.item_key=f.item_key AND r.file_key=f.file_key AND r.activated
 WHERE f.workflow_id=$2 AND f.item_key=$3 AND f.file_key=$4`, stamp.RestoreID, w.ID, c.ItemKey, key).
				Scan(&input, &assigned, &cost, &route); err != nil {
				return err
			}
			raw, err := json.Marshal(input)
			if err != nil {
				return err
			}
			if privacy.HexHash(raw) != route.InputSHA256 || cost != upload.Reservation(input) {
				return errors.New("import file budget input changed after adoption")
			}
			if (route.Outcome == "UNSEEN" || route.Outcome == "INTERRUPTED") && assigned != nil {
				return errors.New("continued import acquired a writer before opening")
			}
			if route.Outcome == "RETAINED" && assigned == nil {
				return errors.New("retained import assignment disappeared")
			}
			if assigned != nil && *assigned != route.OriginalUploadID {
				return errors.New("import file assignment changed after adoption")
			}
			if route.Outcome == "REMOVED" && assigned == nil {
				released += cost
			}
			total += cost
		}
		if total != reserved || released > c.RemainingBefore || remaining != c.RemainingBefore-released {
			return errors.New("continued import budget counters changed")
		}
	}
	return nil
}
