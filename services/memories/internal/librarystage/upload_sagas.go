package librarystage

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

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
			'active',u.state IN ('PENDING','BOUND') AND NOT a.terminal AND NOT s.tombstoned AND NOT (u.preparation ? 'import'),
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

func checkPendingUploads(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.upload_sagas u
    JOIN app.attachment_slots a ON a.id=u.asset_id
    JOIN app.memories m ON m.id=a.memory_id AND m.owner_id=u.owner_id
    JOIN app.subjects s ON s.id=u.owner_id
    WHERE u.state='PENDING' AND NOT (u.preparation ? 'import') AND (
        a.state<>'RESERVED' OR u.actor_id IS NULL OR a.terminal OR s.tombstoned OR s.state<>'ACTIVE'
        OR NOT s.provisioned OR a.owner_generation<>s.generation
        OR a.memory_generation<>m.lifecycle_generation OR m.state NOT IN ('DRAFT','PUBLISHED')
        OR u.preparation#>>'{fence,asset_generation}' IS DISTINCT FROM a.generation::text
        OR u.preparation#>>'{fence,memory_generation}' IS DISTINCT FROM a.memory_generation::text
        OR u.preparation#>>'{fence,owner_generation}' IS DISTINCT FROM a.owner_generation::text
        OR (SELECT count(*) FROM app.jobs j
            WHERE j.kind='UPLOAD_SAGA' AND j.aggregate_type='upload_saga' AND j.aggregate_id=u.id
              AND (j.owner_id=u.owner_id OR j.owner_id IS NULL) AND j.aggregate_generation=a.generation
              AND j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count<j.max_attempts)<>1
    )
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot inspect pending Memories uploads")
	}
	if invalid {
		return errors.New("pending Memories upload has no matching live reservation and retryable job")
	}
	return nil
}
