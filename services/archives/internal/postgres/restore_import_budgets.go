package postgres

import (
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func AcknowledgeRestoredImportBudget(
	ctx context.Context,
	tx pgx.Tx,
	i wire.ImportBudgetInspection,
	c wire.ImportBudgetCheckpoint,
) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if err = checkArchiveRestoreAccounts(ctx, tx, stamp); err != nil {
		return err
	}
	var ordinal int64
	if err = tx.QueryRow(ctx, `SELECT ordinal FROM app.import_items WHERE workflow_id=$1 AND source_key=$2`, i.Request.ID, i.Request.ItemKey).
		Scan(&ordinal); err != nil {
		return err
	}
	e, err := restoreImportCatalogEntry(
		ctx,
		tx,
		stamp,
		importCatalogCursor{Workflow: i.Request.ID, Ordinal: ordinal},
	)
	if err != nil {
		return err
	}
	done, err := importCheckpointMaterialized(ctx, tx, e)
	if err != nil {
		return err
	}
	if !done || e.Budget == nil || !reflect.DeepEqual(*e.Budget, i) || c.Stamp != stamp ||
		c.Workflow != i.Request.Workflow ||
		c.ItemKey != i.Request.ItemKey ||
		c.InspectionSHA256 != i.Digest() ||
		len(c.Files) != len(i.Request.Files) {
		return errors.New("canonical budget acknowledgment mismatch")
	}
	for n, file := range i.Request.Files {
		if c.Files[n] != file.Key {
			return errors.New("canonical budget file order changed")
		}
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO app.restore_import_budgets(restore_id,workflow_id,item_key,destination_epoch,record,activated) VALUES($1,$2,$3,$4,$5,true)
 ON CONFLICT(restore_id,workflow_id,item_key) DO UPDATE SET record=excluded.record WHERE app.restore_import_budgets.record=excluded.record`,
		stamp.RestoreID,
		i.Request.ID,
		i.Request.ItemKey,
		stamp.Epoch,
		c,
	)
	if err == nil && tag.RowsAffected() != 1 {
		return errors.New("canonical budget checkpoint changed")
	}
	return err
}
