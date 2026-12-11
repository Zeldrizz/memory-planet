package restorearchives

import (
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func CheckImportContinuation(ctx context.Context, tx pgx.Tx, c wire.ImportContinuation) (bool, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return false, err
	}
	if !c.Valid() || c.Import.Stamp != stamp {
		return false, errors.New("invalid import workflow continuation")
	}
	var old wire.ImportContinuation
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_import_continuations WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, c.Import.Workflow.ID).
		Scan(&old)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !reflect.DeepEqual(c, old) {
		return false, errors.New("import workflow continuation changed")
	}
	return true, nil
}
func SaveImportContinuation(ctx context.Context, tx pgx.Tx, c wire.ImportContinuation) error {
	if _, err := CheckImportContinuation(ctx, tx, c); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_continuations(restore_id,workflow_id,record) VALUES($1,$2,$3) ON CONFLICT(restore_id,workflow_id) DO NOTHING`,
		c.Import.Stamp.RestoreID,
		c.Import.Workflow.ID,
		c,
	)
	return err
}
