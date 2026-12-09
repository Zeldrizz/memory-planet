package postgres

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
)

// Expiration closes only the transfer lineage that is still current. Physical
// deletion uses exactly the same independently journaled logical close as a
// user cancellation; a timestamp alone is never a storage deletion permission.
func (s *Store) ReconcileUploads(ctx context.Context) error {
	type candidate struct{ owner, id string }
	var candidates []candidate
	rows, err := s.Pool.Query(ctx, `SELECT u.owner_id::text,u.id::text FROM app.upload_sessions u
        JOIN app.physical_assets a ON a.id=u.asset_id WHERE a.recovery_epoch=$1
        AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id)
        AND (u.state='REJECTED' OR (u.state='STORED' AND a.state='FAILED' AND NOT a.original_available) OR (u.state IN ('INITIALIZING','UPLOADING','FINALIZING') AND
            (u.expires_at<=now() OR EXISTS(SELECT 1 FROM app.jobs j WHERE j.aggregate_id=u.id
                AND j.aggregate_generation=u.generation AND j.kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE') AND j.state='FAILED'))))
        ORDER BY u.expires_at,u.id LIMIT 32`, s.Epoch)
	if err != nil {
		return Translate(err)
	}
	for rows.Next() {
		var item candidate
		if err = rows.Scan(&item.owner, &item.id); err != nil {
			rows.Close()
			return err
		}
		candidates = append(candidates, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, item := range candidates {
		err = s.reconcileUpload(ctx, item.owner, item.id)
		if fault.Code(err) == "resource_not_found" {
			continue
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// The routing adapter enters the explicit owner before this recheck.
func (s *Store) reconcileUpload(ctx context.Context, owner, id string) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var ownerGeneration int64
		if err := tx.QueryRow(ctx, `SELECT generation FROM app.storage_accounts WHERE owner_id=$1 AND NOT tombstoned FOR UPDATE`, owner).
			Scan(&ownerGeneration); err != nil {
			return err
		}
		action := wire.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Reason: "EXPIRED"}
		f := &action.Fence
		var state string
		var expired bool
		err := tx.QueryRow(ctx, `SELECT a.id::text,u.id::text,a.owner_id::text,a.memory_id::text,a.generation,
                a.memory_generation,a.owner_generation,a.recovery_epoch::text,u.state,u.expires_at<=now()
                FROM app.upload_sessions u JOIN app.physical_assets a ON a.id=u.asset_id AND a.owner_id=u.owner_id
                WHERE u.id=$1 AND u.owner_id=$2 AND a.owner_generation=$3 AND a.recovery_epoch=$4
                AND NOT EXISTS(SELECT 1 FROM app.upload_cancellations c WHERE c.upload_id=u.id)
                AND (u.state='REJECTED' OR (u.state='STORED' AND a.state='FAILED' AND NOT a.original_available) OR (u.state IN ('INITIALIZING','UPLOADING','FINALIZING') AND
                (u.expires_at<=now() OR EXISTS(SELECT 1 FROM app.jobs j WHERE j.aggregate_id=u.id
                    AND j.aggregate_generation=u.generation AND j.kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE') AND j.state='FAILED'))))
                FOR UPDATE OF a,u`, id, owner, ownerGeneration, s.Epoch).
			Scan(&f.AssetID, &f.UploadID, &f.OwnerID, &f.MemoryID, &f.AssetGeneration, &f.MemoryGeneration, &f.OwnerGeneration, &f.RecoveryEpoch, &state, &expired)
		if err != nil {
			return err
		}
		next := "EXPIRED"
		if state == "REJECTED" || state == "STORED" || !expired {
			action.Reason = "REJECTED"
			next = "REJECTED"
		}
		return admitCancellation(ctx, tx, action, next)
	})
}
