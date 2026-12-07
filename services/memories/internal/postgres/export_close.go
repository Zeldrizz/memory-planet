package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

// Closing creates an irreversible tombstone even when it arrives before the
// initial snapshot request. Late retries cannot recreate personal metadata.
func (s *Store) CloseExportSnapshot(
	ctx context.Context,
	w wire.Workflow,
	status identity.AccountStatus,
) (wire.CloseReceipt, error) {
	out := wire.CloseReceipt{Workflow: w}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := s.lockExportOwner(ctx, tx, w, status, true); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.export_snapshots(id,owner_id,generation,owner_generation,recovery_epoch,state)
   VALUES($1,$2,$3,$4,$5,'CLOSED') ON CONFLICT(id) DO UPDATE SET state='CLOSED',generation=excluded.generation,
   library=NULL WHERE app.export_snapshots.owner_id=excluded.owner_id
   AND app.export_snapshots.owner_generation=excluded.owner_generation AND app.export_snapshots.recovery_epoch=excluded.recovery_epoch
   AND app.export_snapshots.generation<=excluded.generation`,
			w.ID,
			w.OwnerID,
			w.Generation,
			w.OwnerGeneration,
			w.RecoveryEpoch,
		)
		if err != nil {
			return err
		}
		var closed bool
		if err = tx.QueryRow(ctx, `SELECT state='CLOSED' AND owner_id=$2 AND generation=$3 AND owner_generation=$4 AND recovery_epoch=$5
   FROM app.export_snapshots WHERE id=$1 FOR UPDATE`, w.ID, w.OwnerID, w.Generation, w.OwnerGeneration, w.RecoveryEpoch).
			Scan(&closed); err != nil {
			return err
		}
		if !closed {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`DELETE FROM app.export_snapshot_items WHERE ctid IN(SELECT ctid FROM app.export_snapshot_items WHERE snapshot_id=$1 LIMIT 100)`,
			w.ID,
		); err != nil {
			return err
		}
		out.Closed = true
		return tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.export_snapshot_items WHERE snapshot_id=$1)`, w.ID).
			Scan(&out.Complete)
	})
	return out, err
}
