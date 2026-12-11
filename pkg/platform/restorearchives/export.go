package restorearchives

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func CheckExport(ctx context.Context, tx pgx.Tx, c wire.ArchiveExport) (bool, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return false, err
	}
	if !c.Valid() || c.Stamp != stamp {
		return false, errors.New("invalid archive export binding")
	}
	var old wire.ArchiveExport
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_archive_exports WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, c.Workflow.ID).
		Scan(&old)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if old != c {
		return false, errors.New("archive export changed")
	}
	return true, nil
}
func SaveExport(ctx context.Context, tx pgx.Tx, c wire.ArchiveExport, complete bool) error {
	if _, err := CheckExport(ctx, tx, c); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_archive_exports(restore_id,workflow_id,record,complete) VALUES($1,$2,$3,$4)
 ON CONFLICT(restore_id,workflow_id) DO UPDATE SET complete=excluded.complete`,
		c.Stamp.RestoreID,
		c.Workflow.ID,
		c,
		complete,
	)
	return err
}
