package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/attachments"
)

// The caller holds owner and workflow locks. Already stored files are normal
// user content and survive import cancellation. Only incomplete uploads enter
// the existing journaled slot-cancellation and physical-cleanup protocol.
func cancelImportedUploads(ctx context.Context, tx pgx.Tx, owner, id string) error {
	rows, err := tx.Query(ctx, `SELECT a.id::text,u.id::text,a.owner_id::text,a.memory_id::text,
  a.generation,a.memory_generation,a.owner_generation,a.recovery_epoch::text
  FROM app.import_budget_files f JOIN app.upload_sessions u ON u.id=f.upload_id
  JOIN app.physical_assets a ON a.id=u.asset_id
  WHERE f.workflow_id=$1 AND u.owner_id=$2 AND u.state IN('INITIALIZING','UPLOADING','FINALIZING','REJECTED')
   AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id)
  ORDER BY u.id LIMIT 32 FOR UPDATE OF a,u`, id, owner)
	if err != nil {
		return err
	}
	var actions []attachments.Action
	for rows.Next() {
		action := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD"}
		f := &action.Fence
		if err = rows.Scan(
			&f.AssetID,
			&f.UploadID,
			&f.OwnerID,
			&f.MemoryID,
			&f.AssetGeneration,
			&f.MemoryGeneration,
			&f.OwnerGeneration,
			&f.RecoveryEpoch,
		); err != nil {
			rows.Close()
			return err
		}
		actions = append(actions, action)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, action := range actions {
		if err = admitCancellation(ctx, tx, action, "ABORTING"); err != nil {
			return err
		}
	}
	return nil
}
