package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func (s *Store) PlanCleanup(ctx context.Context, job jobs.Job) (storage.CleanupPlan, error) {
	out := storage.CleanupPlan{BlobIDs: []string{}}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var owner string
		if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, job.OwnerID).
			Scan(&owner); err != nil {
			return err
		}
		var raw []byte
		if err := tx.QueryRow(ctx, `SELECT action,state FROM app.attachment_actions WHERE id=$1 AND owner_id=$2 FOR UPDATE`, job.AggregateID, owner).
			Scan(&raw, &out.State); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &out.Action); err != nil {
			return err
		}
		if out.Action.ID != job.AggregateID || out.Action.Fence.OwnerID != owner || attachment.Validate(out.Action, s.Epoch) != nil {
			return fault.New("state_conflict")
		}
		if out.State == "COMPLETE" || out.State == "OBSOLETE" {
			return nil
		}
		if out.State != "ACCEPTED" || out.Action.Fence.RecoveryEpoch != s.Epoch ||
			(out.Action.Kind != "CANCEL_UPLOAD" && out.Action.Kind != "DETACH") {
			return fault.New("state_conflict")
		}
		var assetState string
		var original string
		var generation int64
		if err := tx.QueryRow(ctx, `SELECT state,generation,original_blob_id::text FROM app.physical_assets
            WHERE id=$1 AND owner_id=$2 FOR UPDATE`, out.Action.Fence.AssetID, owner).Scan(&assetState, &generation, &original); err != nil {
			return err
		}
		if generation > out.Action.Fence.AssetGeneration+1 {
			// A newer action owns the asset lifecycle. The old command must
			// finish without deleting blobs or changing the newer generation.
			if err := jobFence(ctx, tx, job); err != nil {
				return err
			}
			out.State = "OBSOLETE"
			return finishCleanupAction(ctx, tx, owner, out.Action.ID, out.State)
		}
		if assetState != "PURGING" || generation != out.Action.Fence.AssetGeneration+1 {
			return fault.New("state_conflict")
		}
		if err := jobFence(ctx, tx, job); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT object_key FROM app.blob_objects WHERE id=$1 AND owner_id=$2 AND asset_id=$3 AND recovery_epoch=$4`, original, owner, out.Action.Fence.AssetID, s.Epoch).
			Scan(&out.OriginalKey); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id::text FROM app.blob_objects WHERE owner_id=$1 AND
            (id=$2 OR asset_id=$3) ORDER BY id FOR UPDATE`, owner, original, out.Action.Fence.AssetID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			out.BlobIDs = append(out.BlobIDs, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE app.blob_objects SET state='RETIRED',retirement_id=$2
            WHERE id=ANY($1::uuid[]) AND state IN ('RESERVED','AVAILABLE','RETIRED')`, out.BlobIDs, out.Action.ID)
		return err
	})
	return out, err
}
func (s *Store) CompleteCleanup(ctx context.Context, job jobs.Job) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var owner string
		if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, job.OwnerID).
			Scan(&owner); err != nil {
			return err
		}
		var raw []byte
		var state string
		if err := tx.QueryRow(ctx, `SELECT action,state FROM app.attachment_actions WHERE id=$1 AND owner_id=$2 FOR UPDATE`, job.AggregateID, owner).
			Scan(&raw, &state); err != nil {
			return err
		}
		if state == "COMPLETE" || state == "OBSOLETE" {
			return nil
		}
		var action wire.Action
		if err := json.Unmarshal(raw, &action); err != nil {
			return err
		}
		if action.ID != job.AggregateID || action.Fence.OwnerID != owner || attachment.Validate(action, s.Epoch) != nil ||
			state != "ACCEPTED" || (action.Kind != "CANCEL_UPLOAD" && action.Kind != "DETACH") {
			return fault.New("state_conflict")
		}
		var remaining bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.blob_objects WHERE
            (id IN (SELECT original_blob_id FROM app.physical_assets WHERE id=$1) OR asset_id=$1) AND state<>'DELETED')`, action.Fence.AssetID).Scan(&remaining); err != nil {
			return err
		}
		if remaining {
			return fault.New("state_conflict")
		}
		if err := jobFence(ctx, tx, job); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `WITH released AS (UPDATE app.upload_sessions SET reservation_settled=true,
            state=CASE WHEN state='ABORTING' THEN 'ABORTED' ELSE state END,updated_at=now()
            WHERE id=$1 AND NOT reservation_settled RETURNING reservation_bytes)
            UPDATE app.storage_accounts SET reserved_bytes=reserved_bytes-(SELECT reservation_bytes FROM released),
                version=version+1,updated_at=now() WHERE owner_id=$2 AND EXISTS(SELECT 1 FROM released)`, action.Fence.UploadID, owner); err != nil {
			return err
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.physical_assets SET state='PURGED',original_available=false,manifest_id=NULL,
            metadata='{}',filename='',updated_at=now() WHERE id=$1 AND generation=$2 AND state='PURGING'`,
			action.Fence.AssetID,
			action.Fence.AssetGeneration+1,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return finishCleanupAction(ctx, tx, owner, action.ID, "COMPLETE")
	})
}

// finishCleanupAction commits the terminal ledger state and its receipt job
// together, so a worker restart cannot lose the cross-service acknowledgement.
func finishCleanupAction(ctx context.Context, tx pgx.Tx, owner, actionID, state string) error {
	if _, err := tx.Exec(ctx,
		`UPDATE app.attachment_actions SET state=$2 WHERE id=$1`, actionID, state); err != nil {
		return err
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
            VALUES($1,'ACTION_RECEIPT','attachment_action',$2,$3,2147483647) ON CONFLICT(dedupe_key) DO NOTHING`,
		owner, actionID, "action-receipt:"+actionID)
	return err
}

func (s *Store) ActionReceipt(ctx context.Context, owner, id string) (wire.ActionReceipt, error) {
	var out wire.ActionReceipt
	var hash []byte
	err := s.Pool.QueryRow(ctx, `SELECT id::text,action_hash,state FROM app.attachment_actions WHERE id=$1 AND owner_id=$2`, id, owner).
		Scan(&out.ID, &hash, &out.State)
	if err != nil {
		return wire.ActionReceipt{}, Translate(err)
	}
	out.ActionHash = hex.EncodeToString(hash)
	if !out.Valid() {
		return wire.ActionReceipt{}, fault.New("state_conflict")
	}
	return out, nil
}
