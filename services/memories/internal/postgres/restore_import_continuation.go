package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// The caller must inspect the original admission in the same transaction.
// No prior upload, attachment, user title or caption is changed here.
func ActivateRestoredImportFile(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportFileInspection,
	c wire.ImportFileCheckpoint,
) error {
	tag, err := tx.Exec(ctx, `UPDATE app.import_file_continuations SET activated=true
 WHERE restore_id=$1 AND workflow_id=$2 AND item_key=$3 AND file_key=$4
 AND record->>'inspection_sha256'=$5 AND record->>'outcome'=$6`, i.Stamp.RestoreID, i.Request.ID, i.Request.ItemKey, i.Request.FileKey, i.Digest(), c.Outcome)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("missing import file continuation")
	}
	return err
}
