package restorearchives

import (
	"context"
	"encoding/json"
	"errors"

	"memoryplanet/contracts/privacy"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// SaveImportFile never treats a previous acknowledgment as a substitute for
// recomputing the current result at the domain owner.
func SaveImportFile(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportFileInspection,
	out wire.ImportFileCheckpoint,
) error {
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_files(restore_id,workflow_id,item_key,file_key,request_hash,result_hash)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(restore_id,workflow_id,item_key,file_key) DO UPDATE SET result_hash=excluded.result_hash
 WHERE app.restore_import_files.request_hash=excluded.request_hash AND app.restore_import_files.result_hash=excluded.result_hash`,
		i.Stamp.RestoreID,
		i.Request.ID,
		i.Request.ItemKey,
		i.Request.FileKey,
		i.Digest(),
		privacy.HexHash(raw),
	)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("import file checkpoint changed")
	}
	if err != nil {
		return err
	}
	return StageImportFileContinuation(ctx, tx, i, out)
}
