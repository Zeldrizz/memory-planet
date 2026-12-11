package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/archives"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/restorearchives"
)

func ResumeUnappliedImport(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ArchiveImport,
) (wire.ArchiveImportReceipt, error) {
	out := wire.ArchiveImportReceipt{Import: i, Owner: "memories"}
	repeat, err := restorearchives.CheckImport(ctx, tx, i)
	if err != nil {
		return out, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, i.Stamp); err != nil {
		return out, err
	}
	var applied bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.import_memory_receipts WHERE workflow_id=$1)
 OR EXISTS(SELECT 1 FROM app.import_library_receipts WHERE workflow_id=$1)`, i.Workflow.ID).Scan(&applied)
	if err != nil {
		return out, err
	}
	if applied {
		return out, errors.New("import already has logical effects")
	}
	var own archives.Workflow
	var closed bool
	err = tx.QueryRow(ctx, `SELECT id::text,owner_id::text,generation,owner_generation,recovery_epoch::text,closed FROM app.import_workflows WHERE id=$1 FOR UPDATE`, i.Workflow.ID).
		Scan(&own.ID, &own.OwnerID, &own.Generation, &own.OwnerGeneration, &own.RecoveryEpoch, &closed)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err == nil {
		own.Kind = "IMPORT"
		if closed || (own != i.Workflow && !(repeat && own == i.Destination())) {
			return out, errors.New("logical import fence changed")
		}
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.import_workflows(id,owner_id,generation,owner_generation,recovery_epoch)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO UPDATE SET recovery_epoch=excluded.recovery_epoch`,
		i.Workflow.ID,
		i.Workflow.OwnerID,
		i.Workflow.Generation,
		i.Workflow.OwnerGeneration,
		i.Stamp.Epoch,
	)
	if err != nil {
		return out, err
	}
	out.Complete = true
	return out, restorearchives.SaveImport(ctx, tx, i, true)
}
