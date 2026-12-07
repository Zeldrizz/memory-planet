package restorearchives

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func CheckImport(ctx context.Context, tx pgx.Tx, c wire.ArchiveImport) (bool, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return false, err
	}
	if !c.Valid() || c.Stamp != stamp {
		return false, errors.New("invalid archive import binding")
	}
	var old wire.ArchiveImport
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_archive_imports WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, c.Workflow.ID).
		Scan(&old)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if old != c {
		return false, errors.New("archive import changed")
	}
	return true, nil
}
func SaveImport(ctx context.Context, tx pgx.Tx, c wire.ArchiveImport, complete bool) error {
	if _, err := CheckImport(ctx, tx, c); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_archive_imports(restore_id,workflow_id,record,complete) VALUES($1,$2,$3,$4)
 ON CONFLICT(restore_id,workflow_id) DO UPDATE SET complete=excluded.complete`,
		c.Stamp.RestoreID,
		c.Workflow.ID,
		c,
		complete,
	)
	return err
}
