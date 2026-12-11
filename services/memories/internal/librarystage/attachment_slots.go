package librarystage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/shardstage"
)

// The result hash includes the recovery epoch. Only rebind a receipt if the
// frozen logical row reconstructs its exact original payload.
func attachmentSlots(epoch string) shardstage.Projection {
	p := owned("attachment_slots", "owner_id", "id", `
		id owner_id memory_id upload_session_id state kind display_name caption position generation memory_generation
		owner_generation version physical_revision descriptor failure_code created_at updated_at request_hash physical_hash terminal`)
	p.Source = `SELECT ` + shardstage.Destination("a.owner_id") + `, jsonb_build_object(
		'record',to_jsonb(a), 'hash',encode(a.physical_hash,'hex'),
		'result',jsonb_build_object(
			'fence',jsonb_build_object('asset_id',a.id,'upload_id',a.upload_session_id,'memory_id',a.memory_id,
				'owner_id',a.owner_id,'asset_generation',a.generation,'memory_generation',a.memory_generation,
				'owner_generation',a.owner_generation,'recovery_epoch',c.recovery_epoch),
			'revision',a.physical_revision,'state',a.state,
			'descriptor',a.descriptor,'failure_code',coalesce(a.failure_code,'')
		)
	) FROM app.attachment_slots a CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Transform = func(raw json.RawMessage) (json.RawMessage, error) {
		var row struct {
			Record map[string]json.RawMessage `json:"record"`
			Hash   string                     `json:"hash"`
			Result wire.Result                `json:"result"`
		}
		if err := json.Unmarshal(raw, &row); err != nil || row.Record == nil {
			return nil, errors.New("invalid staged attachment receipt")
		}
		if row.Hash == "" {
			return json.Marshal(row.Record)
		}
		original, err := json.Marshal(row.Result)
		if err != nil {
			return nil, err
		}
		hash := sha256.Sum256(original)
		if hex.EncodeToString(hash[:]) != row.Hash {
			return json.Marshal(row.Record)
		}
		row.Result.Fence.RecoveryEpoch = epoch
		rebound, err := json.Marshal(row.Result)
		if err != nil {
			return nil, err
		}
		hash = sha256.Sum256(rebound)
		row.Record["physical_hash"], err = json.Marshal(`\x` + hex.EncodeToString(hash[:]))
		if err != nil {
			return nil, err
		}
		return json.Marshal(row.Record)
	}
	return p
}
