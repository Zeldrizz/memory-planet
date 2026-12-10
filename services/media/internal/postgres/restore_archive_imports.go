package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

func ResumeUnappliedImport(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ArchiveImport,
) (wire.ArchiveImportReceipt, error) {
	out := wire.ArchiveImportReceipt{Import: i, Owner: "media"}
	repeat, err := restorearchives.CheckImport(ctx, tx, i)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, i.Stamp); err != nil {
		return out, err
	}
	if err = verifyRestoreSourcePins(ctx, tx, i.Stamp); err != nil {
		return out, err
	}
	own, err := archiveReservation(ctx, tx, i.Workflow.ID)
	if err != nil {
		return out, err
	}
	if (own.Workflow != i.Workflow && !(repeat && own.Workflow == i.Destination())) || own.Released ||
		own.State != "ACTIVE" ||
		own.Bytes < i.Bytes {
		return out, errors.New("import reservation mismatch")
	}
	var valid bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.upload_sessions u JOIN app.blob_objects b ON b.id=u.blob_id
 JOIN app.restore_objects r ON r.blob_id=b.id AND r.restore_id=$1
 WHERE u.id=$2 AND u.archive_workflow_id=$3 AND u.owner_id=$4 AND u.state='STORED' AND u.storage_id IS NULL
 AND u.reservation_settled AND u.expected_bytes=$6 AND u.expected_sha256=$7
 AND b.owner_id=$4 AND b.archive_workflow_id=$3 AND b.purpose='IMPORT' AND b.recovery_epoch=$5
 AND b.state='AVAILABLE' AND b.health='HEALTHY' AND b.actual_bytes=$6 AND b.expected_bytes=$6 AND b.sha256=$7
 AND b.object_key=r.target_key AND r.bytes=$6 AND r.sha256=$7 AND r.verified_at IS NOT NULL AND (r.write_claimed_at IS NOT NULL OR r.replica_pinned))
 AND NOT EXISTS(SELECT 1 FROM app.import_item_budgets WHERE workflow_id=$3)
 AND NOT EXISTS(SELECT 1 FROM app.import_file_writes WHERE workflow_id=$3)
 AND NOT EXISTS(SELECT 1 FROM app.upload_sessions WHERE archive_workflow_id=$3 AND id<>$2)`,
		i.Stamp.RestoreID, i.UploadID, i.Workflow.ID, i.Workflow.OwnerID, i.Stamp.Epoch, i.Bytes, i.SHA256).
		Scan(&valid)
	if err != nil {
		return out, err
	}
	if !valid {
		return out, errors.New("unverified import source or prior physical effects")
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.archive_workflows SET recovery_epoch=$2,updated_at=now() WHERE id=$1`,
		i.Workflow.ID,
		i.Stamp.Epoch,
	); err != nil {
		return out, err
	}
	out.Complete = true
	return out, restorearchives.SaveImport(ctx, tx, i, true)
}
