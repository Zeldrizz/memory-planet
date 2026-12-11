package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/workflow"
)

// Retain only the small per-item outcome report while the owner can still
// inspect it. Expiry/account deletion scrubs these final titles as well.
func cleanImportItems(ctx context.Context, tx pgx.Tx, j workflow.Lease) (bool, error) {
	var retain bool
	if err := tx.QueryRow(ctx, `SELECT w.kind='IMPORT' AND w.expires_at>clock_timestamp() AND NOT o.tombstoned
  FROM app.workflows w JOIN app.owners o ON o.id=w.owner_id WHERE w.id=$1`, j.ID).Scan(&retain); err != nil {
		return false, err
	}
	var err error
	if retain {
		_, err = tx.Exec(
			ctx,
			`UPDATE app.import_item_files SET preparation='{}' WHERE workflow_id=$1 AND (item_key,file_key) IN(
   SELECT item_key,file_key FROM app.import_item_files WHERE workflow_id=$1 AND preparation<>'{}'::jsonb ORDER BY item_key,file_key LIMIT 100)`,
			j.ID,
		)
	} else {
		_, err = tx.Exec(
			ctx,
			`DELETE FROM app.import_item_files WHERE workflow_id=$1 AND (item_key,file_key) IN(
   SELECT item_key,file_key FROM app.import_item_files WHERE workflow_id=$1 ORDER BY item_key,file_key LIMIT 100)`,
			j.ID,
		)
	}
	if err != nil {
		return false, err
	}
	if retain {
		_, err = tx.Exec(
			ctx,
			`UPDATE app.import_items SET source_snapshot=jsonb_build_object('title',source_snapshot->>'title'),
   payload_erased=true,state=CASE WHEN $2='CANCELLED' AND state<>'APPLIED' THEN 'CANCELLED' ELSE state END,
   error_code=CASE WHEN $2='CANCELLED' AND state<>'APPLIED' THEN 'import_cancelled' ELSE error_code END
   WHERE workflow_id=$1 AND ordinal IN(SELECT ordinal FROM app.import_items
    WHERE workflow_id=$1 AND NOT payload_erased ORDER BY ordinal LIMIT 100)`,
			j.ID,
			j.State,
		)
	} else {
		_, err = tx.Exec(ctx, `DELETE FROM app.import_items WHERE workflow_id=$1 AND ordinal IN(
   SELECT ordinal FROM app.import_items i WHERE workflow_id=$1 AND NOT EXISTS(SELECT 1 FROM app.import_item_files f WHERE f.workflow_id=i.workflow_id AND f.item_key=i.source_key) ORDER BY ordinal LIMIT 100)`, j.ID)
	}
	if err != nil {
		return false, err
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.workflows SET reports_retained=$2 WHERE id=$1`,
		j.ID,
		retain,
	); err != nil {
		return false, err
	}
	var complete bool
	err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.import_items WHERE workflow_id=$1
  AND (NOT $2 OR NOT payload_erased)) AND NOT EXISTS(SELECT 1 FROM app.import_item_files WHERE workflow_id=$1 AND (NOT $2 OR preparation<>'{}'::jsonb))`, j.ID, retain).Scan(&complete)
	return complete, err
}
