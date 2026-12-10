package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/platform/fault"
)

func (s *Store) ApplyAction(ctx context.Context, action wire.Action) (wire.ActionReceipt, error) {
	hash, hexHash := attachment.Hash(action)
	receipt := wire.ActionReceipt{ID: action.ID, ActionHash: hexHash, State: "ACCEPTED"}
	if err := attachment.Validate(action, s.Epoch); err != nil {
		return receipt, err
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var owner string
		var tombstoned bool
		if err := tx.QueryRow(ctx, `SELECT owner_id::text,tombstoned FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, action.Fence.OwnerID).
			Scan(&owner, &tombstoned); err != nil {
			return err
		}
		if tombstoned && action.Kind == "REPROCESS" {
			return fault.New("state_conflict")
		}
		var previous []byte
		err := tx.QueryRow(ctx, `SELECT action_hash,state FROM app.attachment_actions WHERE id=$1`, action.ID).
			Scan(&previous, &receipt.State)
		if err == nil {
			if !bytes.Equal(previous, hash) {
				return fault.New("idempotency_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var actual wire.Fence
		var state string
		var manifest *string
		var originalAvailable bool
		err = tx.QueryRow(ctx, `SELECT id::text,upload_id::text,memory_id::text,owner_id::text,generation,memory_generation,
            owner_generation,recovery_epoch::text,state,manifest_id::text,original_available FROM app.physical_assets WHERE id=$1 FOR UPDATE`, action.Fence.AssetID).
			Scan(&actual.AssetID, &actual.UploadID, &actual.MemoryID, &actual.OwnerID, &actual.AssetGeneration, &actual.MemoryGeneration,
				&actual.OwnerGeneration, &actual.RecoveryEpoch, &state, &manifest, &originalAvailable)
		if errors.Is(err, pgx.ErrNoRows) {
			if action.Kind == "REPROCESS" {
				return fault.New("state_conflict")
			}
			// A durable negative result must outlive the request: a prepare that
			// arrives later is rejected by this same ledger under the owner lock.
			receipt.State = "COMPLETE"
		} else if err != nil {
			return err
		} else if actual.OwnerID != owner || actual.MemoryID != action.Fence.MemoryID || actual.UploadID != action.Fence.UploadID {
			return fault.New("state_conflict")
		} else if actual.AssetGeneration > action.Fence.AssetGeneration || actual.OwnerGeneration != action.Fence.OwnerGeneration ||
			actual.RecoveryEpoch != action.Fence.RecoveryEpoch || actual.MemoryGeneration > action.Fence.MemoryGeneration {
			receipt.State = "OBSOLETE"
		} else if state == "PURGED" {
			// Repeated logical cleanup after restore/trash is already satisfied.
			// A removed physical row cannot advance to each later logical fence.
			receipt.State = "COMPLETE"
		} else if actual.AssetGeneration < action.Fence.AssetGeneration {
			// A later logical action can arrive before its physical predecessor.
			// Do not persist a terminal obsolete receipt for work that still must
			// execute once that predecessor has advanced the same asset lineage.
			return fault.New("dependency_unavailable")
		} else {
			if action.ManifestID != "" && (manifest == nil || *manifest != action.ManifestID) {
				return fault.New("state_conflict")
			}
			// Physical processing can finish before Memories accepts file_ready.
			// An exact, authorized cancellation of that logical generation still
			// closes the file, even when the physical row has reached READY.
			next := action.Fence.AssetGeneration + 1
			if action.Kind == "REPROCESS" {
				var applying bool
				if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.economy_requests WHERE asset_id=$1 AND state='APPLYING')`, actual.AssetID).
					Scan(&applying); err != nil {
					return err
				}
				if applying {
					return fault.New("dependency_unavailable")
				}
				if !originalAvailable || (state != "READY" && state != "FAILED") {
					return fault.New("state_conflict")
				}

				if _, err = tx.Exec(
					ctx,
					`UPDATE app.economy_requests SET state='FAILED',error_code='asset_changed',updated_at=now()
                    WHERE asset_id=$1 AND state='PENDING'`,
					actual.AssetID,
				); err != nil {
					return err
				}
				if _, err = tx.Exec(ctx, `UPDATE app.physical_assets SET generation=$2,memory_generation=$3,
                    state='VERIFYING',revision=revision+1,manifest_id=NULL,updated_at=now() WHERE id=$1`, actual.AssetID, next, action.Fence.MemoryGeneration); err != nil {
					return err
				}
				if _, err = tx.Exec(
					ctx,
					`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key)
                    VALUES($1,'MEDIA_PROCESS','asset',$2,$3,$4)`,
					owner,
					actual.AssetID,
					next,
					"reprocess:"+action.ID,
				); err != nil {
					return err
				}
			} else {
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.physical_assets SET generation=$2,state='PURGING',revision=revision+1,
                    updated_at=now() WHERE id=$1`,
					actual.AssetID,
					next,
				); err != nil {
					return err
				}
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.upload_sessions SET state='ABORTING',generation=generation+1,updated_at=now()
                    WHERE id=$1 AND state NOT IN ('STORED','ABORTING','ABORTED','EXPIRED','REJECTED')`,
					actual.UploadID,
				); err != nil {
					return err
				}
				if _, err = tx.Exec(
					ctx,
					`UPDATE app.jobs SET state='CANCELLED',lease_until=NULL,updated_at=now()
                    WHERE aggregate_id IN ($1,$2) AND kind IN ('UPLOAD_INIT','UPLOAD_COMPLETE','MEDIA_PROCESS','MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT')
                    AND state IN ('PENDING','RUNNING','RETRY_WAIT')`,
					actual.AssetID,
					actual.UploadID,
				); err != nil {
					return err
				}
				if _, err = tx.Exec(
					ctx,
					`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
                    VALUES($1,'ATTACHMENT_CLEANUP','attachment_action',$2,$3,2147483647)`,
					owner,
					action.ID,
					"attachment-cleanup:"+action.ID,
				); err != nil {
					return err
				}
			}
		}
		raw, err := json.Marshal(action)
		if err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.attachment_actions(id,action,action_hash,owner_id,asset_id,state)
            VALUES($1,$2,$3,$4,$5,$6)`,
			action.ID,
			raw,
			hash,
			owner,
			action.Fence.AssetID,
			receipt.State,
		)
		return err
	})
	return receipt, err
}
