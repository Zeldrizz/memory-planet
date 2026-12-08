package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

// A Media admission has already fenced the transfer. The transport verifies it
// with Media before this local transaction. No callback can reopen the slot.
func (s *Store) CloseCancelledUpload(
	ctx context.Context,
	action wire.Action,
	keys securetoken.Keyring,
) (wire.Action, error) {
	if !action.Valid() || action.Kind != "CANCEL_UPLOAD" || action.ManifestID != "" || action.NextGeneration != 0 ||
		action.Fence.RecoveryEpoch != s.Epoch || (action.Reason != "" && action.Reason != "EXPIRED" && action.Reason != "REJECTED") {
		return wire.Action{}, fault.New("invalid_request")
	}
	out := action
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		current, _, err := lockAttachment(ctx, tx, action.Fence, s.Epoch)
		if err != nil {
			return err
		}
		var oldFence []byte
		var kind, reason string
		err = tx.QueryRow(ctx, `SELECT kind,fence,reason FROM app.attachment_actions WHERE id=$1`, action.ID).
			Scan(&kind, &oldFence, &reason)
		if err == nil {
			var previous wire.Fence
			if err = json.Unmarshal(oldFence, &previous); err != nil {
				return err
			}
			if kind != action.Kind || previous != action.Fence || reason != action.Reason {
				return fault.New("idempotency_conflict")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		encoded, err := json.Marshal(action.Fence)
		if err != nil {
			return err
		}
		// The upload saga may already have admitted the same compensation.
		// Reuse that exact action instead of inventing a competing cleanup.
		err = tx.QueryRow(ctx, `SELECT id::text,reason FROM app.attachment_actions WHERE asset_id=$1 AND kind=$2 AND fence=$3`, action.Fence.AssetID, action.Kind, encoded).
			Scan(&out.ID, &out.Reason)
		if err == nil {
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// A concurrent restrictive memory/account operation can have closed
		// the slot already. Preserve its newer fence and still clean this
		// admitted earlier physical generation. Never close a newer live slot.
		if !current.Terminal && current.Fence != action.Fence {
			return fault.New("state_conflict")
		}
		if current.Fence.OwnerID != action.Fence.OwnerID || current.Fence.MemoryID != action.Fence.MemoryID ||
			current.Fence.UploadID != action.Fence.UploadID {
			return fault.New("state_conflict")
		}
		intent, err := privacyIntent(
			ctx,
			tx,
			keys,
			action.Fence.OwnerID,
			"MEDIA_PURGE",
			map[string]string{"asset_id": action.Fence.AssetID},
		)
		if err != nil {
			return err
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.attachment_actions(id,asset_id,owner_id,kind,fence,privacy_intent_id,reason)
            VALUES($1,$2,$3,$4,$5,$6,$7)`,
			action.ID,
			action.Fence.AssetID,
			action.Fence.OwnerID,
			action.Kind,
			encoded,
			intent,
			action.Reason,
		); err != nil {
			return err
		}
		if !current.Terminal {
			if current.State != "RESERVED" && current.State != "AWAITING_UPLOAD" &&
				!(action.Reason == "REJECTED" && current.State == "FAILED" && !current.Descriptor.OriginalAvailable) {
				return fault.New("state_conflict")
			}
			_, err = tx.Exec(
				ctx,
				`UPDATE app.attachment_slots SET terminal=($2=''),state=CASE WHEN $2='' THEN 'CANCELLED' ELSE 'FAILED' END,
                    failure_code=CASE WHEN $2='REJECTED' THEN coalesce(failure_code,'upload_expired_or_cancelled') WHEN $2<>'' THEN 'upload_expired_or_cancelled' END,descriptor='{}',
                    generation=generation+1,version=version+1,updated_at=now() WHERE id=$1`,
				action.Fence.AssetID,
				action.Reason,
			)
		}
		return err
	})
	return out, err
}
