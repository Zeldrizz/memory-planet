// Package restorearchives persists technical offline archive recovery receipts.
// Domain work remains in each database owner's adapter.
package restorearchives

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func Check(ctx context.Context, tx pgx.Tx, c wire.ArchiveClosure) (bool, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return false, err
	}
	if !c.Valid() || c.Stamp != stamp {
		return false, errors.New("invalid archive closure binding")
	}
	var old wire.ArchiveClosure
	err = tx.QueryRow(ctx, `SELECT record FROM app.restore_archive_closures WHERE restore_id=$1 AND workflow_id=$2`, stamp.RestoreID, c.Workflow.ID).
		Scan(&old)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if old != c {
		return false, errors.New("archive closure changed")
	}
	return true, nil
}
func Save(ctx context.Context, tx pgx.Tx, c wire.ArchiveClosure, complete bool) error {
	if _, err := Check(ctx, tx, c); err != nil {
		return err
	}
	_, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_archive_closures(restore_id,workflow_id,record,complete) VALUES($1,$2,$3,$4)
 ON CONFLICT(restore_id,workflow_id) DO UPDATE SET complete=excluded.complete`,
		c.Stamp.RestoreID,
		c.Workflow.ID,
		c,
		complete,
	)
	return err
}
