package storagestage

import (
	"encoding/json"
	"errors"

	"memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/attachment"
	"memoryplanet/platform/shardstage"
)

func attachmentActions(epoch string) shardstage.Projection {
	p := owned("attachment_actions", "id", "id action action_hash owner_id asset_id state created_at")
	p.Source = `SELECT ` + shardstage.Destination("t.owner_id") + `, jsonb_build_object(
		'record',to_jsonb(t),'source_epoch',c.recovery_epoch,'has_asset',a.id IS NOT NULL,'matching_asset',
		a.id IS NOT NULL AND a.owner_id=t.owner_id AND a.memory_id::text=t.action#>>'{fence,memory_id}'
		  AND a.upload_id::text=t.action#>>'{fence,upload_id}'
	) FROM app.attachment_actions t LEFT JOIN app.physical_assets a ON a.id=t.asset_id
	CROSS JOIN app.runtime_control c WHERE c.singleton AND t.action->>'kind' IN ('REPROCESS','DETACH','CANCEL_UPLOAD')`
	p.Transform = func(raw json.RawMessage) (json.RawMessage, error) {
		var row struct {
			Source   string          `json:"source_epoch"`
			HasAsset bool            `json:"has_asset"`
			Matching bool            `json:"matching_asset"`
			Record   json.RawMessage `json:"record"`
		}
		var r struct {
			ID     string             `json:"id"`
			Owner  string             `json:"owner_id"`
			Asset  string             `json:"asset_id"`
			Action attachments.Action `json:"action"`
			Digest string             `json:"action_hash"`
			State  string             `json:"state"`
		}
		if json.Unmarshal(raw, &row) != nil || json.Unmarshal(row.Record, &r) != nil ||
			r.Action.ID != r.ID || r.Asset != r.Action.Fence.AssetID || r.Owner != r.Action.Fence.OwnerID ||
			(row.HasAsset && !row.Matching) {
			return nil, errors.New("Media action does not match the physical attachment")
		}
		if r.Action.Kind != "REPROCESS" {
			// A completed cancellation may precede upload admission. Preserve that
			// fence even when there is no corresponding row in physical_assets.
			if r.State != "COMPLETE" && r.State != "OBSOLETE" {
				return nil, ErrPendingRemoval
			}
			_, digest := attachment.Hash(r.Action)
			if !r.Action.Valid() || r.Digest != "\\x"+digest {
				return nil, errors.New("historical removal fingerprint differs from its instruction")
			}
			return row.Record, nil
		}
		if !row.Matching {
			return nil, errors.New("reprocess action has no physical attachment")
		}
		before, after, err := shardstage.ReprocessFingerprints(r.Action, row.Source, epoch)
		if err != nil {
			return nil, err
		}
		if r.Digest != "\\x"+before {
			return nil, errors.New("reprocess ledger fingerprint differs from its instruction")
		}
		if before == after {
			if r.State == "ACCEPTED" {
				return nil, errors.New("open reprocess ledger belongs to another epoch")
			}
			return row.Record, nil
		}
		var record map[string]json.RawMessage
		if err = json.Unmarshal(row.Record, &record); err != nil {
			return nil, err
		}
		r.Action.Fence.RecoveryEpoch = epoch
		record["action"], err = json.Marshal(r.Action)
		if err != nil {
			return nil, err
		}
		record["action_hash"], err = json.Marshal("\\x" + after)
		if err != nil {
			return nil, err
		}
		return json.Marshal(record)
	}
	return p
}
