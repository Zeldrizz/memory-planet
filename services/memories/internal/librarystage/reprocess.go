package librarystage

import (
	"encoding/json"
	"errors"

	"memoryplanet/contracts/attachments"
	"memoryplanet/platform/shardstage"
)

func reprocessActions(epoch string) shardstage.Projection {
	t := table("attachment_actions", "id", `
		id asset_id owner_id kind fence manifest_id next_generation receipt privacy_intent_id created_at acknowledged_at reason`)
	return shardstage.Projection{
		Table: t,
		Source: `SELECT ` + shardstage.Destination("a.owner_id") + `, jsonb_build_object(
			'record',to_jsonb(a), 'source_epoch',c.recovery_epoch, 'matching_slot',
			s.id IS NOT NULL AND s.owner_id=a.owner_id
			  AND s.upload_session_id::text=a.fence->>'upload_id' AND s.memory_id::text=a.fence->>'memory_id'
		) FROM app.attachment_actions a LEFT JOIN app.attachment_slots s ON s.id=a.asset_id
		CROSS JOIN app.runtime_control c WHERE c.singleton AND a.kind='REPROCESS'`,
		Transform: func(raw json.RawMessage) (json.RawMessage, error) {
			var row struct {
				Source string          `json:"source_epoch"`
				Slot   bool            `json:"matching_slot"`
				Record json.RawMessage `json:"record"`
			}
			var r struct {
				attachments.Action
				Asset   string                     `json:"asset_id"`
				Owner   string                     `json:"owner_id"`
				Receipt *attachments.ActionReceipt `json:"receipt"`
				Intent  *string                    `json:"privacy_intent_id"`
			}
			if json.Unmarshal(raw, &row) != nil || json.Unmarshal(row.Record, &r) != nil ||
				!row.Slot || r.Intent != nil || r.Asset != r.Fence.AssetID || r.Owner != r.Fence.OwnerID {
				return nil, errors.New("reprocess action does not match the logical attachment")
			}
			before, after, err := shardstage.ReprocessFingerprints(r.Action, row.Source, epoch)
			if err != nil {
				return nil, err
			}
			if r.Receipt != nil && (!r.Receipt.Valid() || r.Receipt.ID != r.ID || r.Receipt.ActionHash != before) {
				return nil, errors.New("reprocess receipt does not match its instruction")
			}
			if before == after {
				if r.Receipt == nil || r.Receipt.State == "ACCEPTED" {
					return nil, errors.New("open reprocess instruction belongs to another epoch")
				}
				return row.Record, nil
			}
			var record map[string]json.RawMessage
			if err = json.Unmarshal(row.Record, &record); err != nil {
				return nil, err
			}
			r.Fence.RecoveryEpoch = epoch
			record["fence"], err = json.Marshal(r.Fence)
			if err != nil {
				return nil, err
			}
			if r.Receipt != nil {
				r.Receipt.ActionHash = after
				record["receipt"], err = json.Marshal(r.Receipt)
				if err != nil {
					return nil, err
				}
			}
			return json.Marshal(record)
		},
	}
}
