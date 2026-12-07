package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

// A completed ZIP no longer needs a logical snapshot. This closes only that
// snapshot; it leaves the user's memories and the physical export intact.
func RetainRestoredExport(
	ctx context.Context,
	tx pgx.Tx,
	e wire.ArchiveExport,
) (wire.ArchiveExportReceipt, error) {
	out := wire.ArchiveExportReceipt{Export: e, Owner: "memories"}
	repeat, err := restorearchives.CheckExport(ctx, tx, e)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, e.Stamp); err != nil {
		return out, err
	}
	var own archives.Workflow
	var state string
	err = tx.QueryRow(ctx, `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,state
 FROM app.export_snapshots WHERE id=$1 FOR UPDATE`, e.Workflow.ID).
		Scan(&own.ID, &own.OwnerID, &own.Generation, &own.OwnerGeneration, &own.RecoveryEpoch, &state)
	if err != nil {
		return out, err
	}
	own.Kind = "EXPORT"
	if (own != e.Workflow && !(repeat && own == e.Destination())) ||
		(state != "SEALED" && state != "CLOSED") {
		return out, errors.New("logical export snapshot changed")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.export_snapshots SET state='CLOSED',recovery_epoch=$2,library=NULL WHERE id=$1`,
		own.ID,
		e.Stamp.Epoch,
	); err != nil {
		return out, err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM app.export_snapshot_items WHERE snapshot_id=$1 AND ordinal IN
 (SELECT ordinal FROM app.export_snapshot_items WHERE snapshot_id=$1 ORDER BY ordinal LIMIT 100)`, own.ID); err != nil {
		return out, err
	}
	if err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.export_snapshot_items WHERE snapshot_id=$1)`, own.ID).
		Scan(&out.Complete); err != nil {
		return out, err
	}
	return out, restorearchives.SaveExport(ctx, tx, e, out.Complete)
}
