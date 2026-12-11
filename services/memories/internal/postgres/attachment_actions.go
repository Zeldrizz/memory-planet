package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
)

// A retained instruction may refer to an older generation, but its owner,
// memory and upload IDs must still identify the same logical attachment.
func attachmentActionRow(ctx context.Context, db Database, id, owner string, requireJournal bool) (wire.Action, error) {
	var out wire.Action
	var raw []byte
	var rowOwner, slotOwner, asset, memoryID, uploadID string
	err := db.QueryRow(ctx, `SELECT a.id::text,a.owner_id::text,a.asset_id::text,a.kind,a.fence,
        coalesce(a.manifest_id::text,''),coalesce(a.next_generation,0),a.reason,
        s.owner_id::text,s.memory_id::text,coalesce(s.upload_session_id::text,'')
        FROM app.attachment_actions a
        JOIN app.attachment_slots s ON s.id=a.asset_id
        LEFT JOIN app.privacy_intents p ON p.id=a.privacy_intent_id
        WHERE a.id=$1 AND ($2='' OR a.owner_id=NULLIF($2,'')::uuid)
            AND (NOT $3::boolean OR (a.privacy_intent_id IS NULL AND a.kind IN ('REPROCESS','CANCEL_UPLOAD'))
                OR (p.owner_id=a.owner_id AND p.state='DURABLE'
                    AND p.envelope_hash ~ '^[0-9a-f]{64}$' AND p.envelope_hash=p.journal_reference))`, id, owner, requireJournal).
		Scan(&out.ID, &rowOwner, &asset, &out.Kind, &raw, &out.ManifestID, &out.NextGeneration, &out.Reason,
			&slotOwner, &memoryID, &uploadID)
	if err != nil {
		return wire.Action{}, Translate(err)
	}
	if decodeOwnerJSON(raw, &out.Fence) != nil || !out.Valid() || out.ID != id ||
		out.Fence.AssetID != asset || out.Fence.OwnerID != rowOwner || rowOwner != slotOwner ||
		owner != "" && rowOwner != owner || out.Fence.MemoryID != memoryID || out.Fence.UploadID != uploadID {
		return wire.Action{}, fault.New("dependency_unavailable")
	}
	return out, nil
}

// AttachmentAction is exposed only to the media workload. Pending journal
// receipt means no irreversible deletion authorization can be obtained yet.
func (s *Store) AttachmentAction(ctx context.Context, id string) (wire.Action, error) {
	return attachmentActionRow(ctx, s.Pool, id, "", true)
}
func (s *Store) AcknowledgeAttachmentAction(ctx context.Context, receipt wire.ActionReceipt) error {
	if !receipt.Valid() {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		action, err := attachmentActionRow(ctx, tx, receipt.ID, "", true)
		if err != nil {
			return err
		}
		if action.Fence.RecoveryEpoch != s.Epoch {
			return fault.New("state_conflict")
		}
		raw, err := json.Marshal(action)
		if err != nil {
			return err
		}
		if privacy.HexHash(raw) != receipt.ActionHash {
			return fault.New("state_conflict")
		}
		// Match the global mutation lock order before locking the action ledger.
		if _, err = tx.Exec(
			ctx,
			`SELECT id FROM app.subjects WHERE id=$1 FOR UPDATE`,
			action.Fence.OwnerID,
		); err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`SELECT id FROM app.memories WHERE id=$1 FOR UPDATE`,
			action.Fence.MemoryID,
		); err != nil {
			return err
		}
		current, err := loadSlot(ctx, tx, action.Fence.AssetID, s.Epoch)
		if err != nil {
			return err
		}
		var previous []byte
		if err = tx.QueryRow(ctx, `SELECT receipt FROM app.attachment_actions WHERE id=$1 FOR UPDATE`, receipt.ID).
			Scan(&previous); err != nil {
			return err
		}
		if len(previous) > 0 {
			var old wire.ActionReceipt
			if decodeOwnerJSON(previous, &old) != nil {
				return fault.New("dependency_unavailable")
			}
			if old.ActionHash != receipt.ActionHash {
				return fault.New("state_conflict")
			}
			if !old.Valid() || old.ID != receipt.ID {
				return fault.New("dependency_unavailable")
			}
			if old.State == receipt.State || receipt.State == "ACCEPTED" {
				return nil
			}
			if old.State != "ACCEPTED" {
				return fault.New("state_conflict")
			}
		}
		encoded, err := json.Marshal(receipt)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`UPDATE app.attachment_actions SET receipt=$2,acknowledged_at=coalesce(acknowledged_at,now()) WHERE id=$1`,
			receipt.ID,
			encoded,
		); err != nil {
			return err
		}
		if action.Kind == "DETACH" && receipt.State == "COMPLETE" && current.Terminal &&
			current.Fence.AssetGeneration == action.Fence.AssetGeneration+1 {
			_, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET state='PURGED',descriptor='{}',updated_at=now() WHERE id=$1`,
				action.Fence.AssetID,
			)
		}
		return err
	})
}
