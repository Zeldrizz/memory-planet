package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

// A restored READY result is retained only if its current physical copy was
// verified, and all identity/generation/size/digest bindings still match.
func RetainRestoredExport(
	ctx context.Context,
	tx pgx.Tx,
	e wire.ArchiveExport,
) (wire.ArchiveExportReceipt, error) {
	out := wire.ArchiveExportReceipt{Export: e, Owner: "media"}
	repeat, err := restorearchives.CheckExport(ctx, tx, e)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, e.Stamp); err != nil {
		return out, err
	}
	if err = verifyRestoreSourcePins(ctx, tx, e.Stamp); err != nil {
		return out, err
	}
	own, err := archiveReservation(ctx, tx, e.Workflow.ID)
	if err != nil {
		return out, err
	}
	if (own.Workflow != e.Workflow && !(repeat && own.Workflow == e.Destination())) || own.Released ||
		(own.State != "ACTIVE" && own.State != "RETAINED") || own.Bytes < e.Output.Bytes {
		return out, errors.New("export reservation mismatch")
	}
	var valid bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.blob_objects b JOIN app.restore_objects r ON r.blob_id=b.id AND r.restore_id=$1
 WHERE b.id=$2 AND b.archive_workflow_id=$3 AND b.owner_id=$4 AND b.recovery_epoch=$5 AND b.purpose='EXPORT'
 AND b.state='AVAILABLE' AND b.health='HEALTHY' AND b.object_key=r.target_key AND b.actual_bytes=$6 AND b.expected_bytes=$6
 AND b.sha256=$7 AND r.bytes=$6 AND r.sha256=$7 AND r.verified_at IS NOT NULL AND (r.write_claimed_at IS NOT NULL OR r.replica_pinned))
 AND NOT EXISTS(SELECT 1 FROM app.blob_objects WHERE archive_workflow_id=$3 AND id<>$2 AND state<>'DELETED')
 AND NOT EXISTS(SELECT 1 FROM app.archive_source_pins s JOIN app.pin_workflows p ON p.id=s.pin_id
 JOIN app.blob_objects b ON b.id=s.blob_id WHERE s.workflow_id=$3 AND (p.owner_id<>$4 OR p.caller<>'archives' OR b.owner_id<>$4))`,
		e.Stamp.RestoreID, e.Output.ID, e.Workflow.ID, e.Workflow.OwnerID, e.Stamp.Epoch, e.Output.Bytes, e.Output.SHA256).
		Scan(&valid)
	if err != nil {
		return out, err
	}
	if !valid {
		return out, errors.New("export destination integrity mismatch")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.archive_workflows SET state='RETAINED',recovery_epoch=$2,updated_at=now() WHERE id=$1`,
		e.Workflow.ID,
		e.Stamp.Epoch,
	); err != nil {
		return out, err
	}
	if err = releaseArchivePins(ctx, tx, e.Workflow.ID); err != nil {
		return out, err
	}
	if err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.archive_source_pins WHERE workflow_id=$1)`, e.Workflow.ID).
		Scan(&out.Complete); err != nil {
		return out, err
	}
	return out, restorearchives.SaveExport(ctx, tx, e, out.Complete)
}
