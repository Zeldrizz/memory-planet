package librarystage

import (
	"encoding/json"
	"errors"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/shardstage"
)

func uploadSagas(epoch string) shardstage.Projection {
	t := table("upload_sagas", "id", "id owner_id asset_id preparation state error_code created_at completed_at actor_id")
	return shardstage.Projection{
		Table: t,
		Source: `SELECT ` + shardstage.Destination("u.owner_id") + `, jsonb_build_object(
			'id',u.id,'owner',u.owner_id,'asset',u.asset_id,'memory',a.memory_id,'source_epoch',c.recovery_epoch,
			'active',u.state='BOUND' AND NOT a.terminal AND NOT s.tombstoned AND NOT (u.preparation ? 'import'),
			'record',to_jsonb(u)
		)
		FROM app.upload_sagas u JOIN app.attachment_slots a ON a.id=u.asset_id
		JOIN app.subjects s ON s.id=u.owner_id CROSS JOIN app.runtime_control c WHERE c.singleton`,
		Transform: func(raw json.RawMessage) (json.RawMessage, error) {
			return shardstage.RewriteUploadPreparation(raw, epoch, func(_ shardstage.UploadRow, p wire.Preparation) error {
				input := p.Input
				if uploads.Validate(&input, wire.MaxBytes) != nil || input != p.Input || uploads.Kind(input) != p.Kind {
					return errors.New("stored Memories input is inconsistent")
				}
				return nil
			})
		},
	}
}
