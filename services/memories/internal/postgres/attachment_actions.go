package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
)

func actionRow(ctx context.Context, db Database, id string) (wire.Action, error) {
	var out wire.Action
	var raw []byte
	err := db.QueryRow(ctx, `SELECT a.id::text,a.kind,a.fence,coalesce(a.manifest_id::text,''),coalesce(a.next_generation,0),a.reason
  FROM app.attachment_actions a LEFT JOIN app.privacy_intents p ON p.id=a.privacy_intent_id
  WHERE a.id=$1 AND (a.privacy_intent_id IS NULL OR (p.state='DURABLE' AND p.envelope_hash=p.journal_reference))`, id).
		Scan(&out.ID, &out.Kind, &raw, &out.ManifestID, &out.NextGeneration, &out.Reason)
	if err != nil {
		return out, Translate(err)
	}
	err = json.Unmarshal(raw, &out.Fence)
	return out, err
}

// AttachmentAction is exposed only to the media workload. Pending journal
// receipt means no irreversible deletion authorization can be obtained yet.
func (s *Store) AttachmentAction(ctx context.Context, id string) (wire.Action, error) {
	return actionRow(ctx, s.Pool, id)
}
func (s *Store) AcknowledgeAttachmentAction(ctx context.Context, receipt wire.ActionReceipt) error {
	if receipt.State != "ACCEPTED" && receipt.State != "COMPLETE" && receipt.State != "OBSOLETE" {
		return fault.New("invalid_request")
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		action, err := actionRow(ctx, tx, receipt.ID)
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
			if err = json.Unmarshal(previous, &old); err != nil {
				return err
			}
			if old.ActionHash != receipt.ActionHash {
				return fault.New("state_conflict")
			}
			if old.State == receipt.State || old.State != "ACCEPTED" {
				return nil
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
