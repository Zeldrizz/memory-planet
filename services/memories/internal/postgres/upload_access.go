package postgres

import (
	"context"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func (s *Store) AuthorizeUpload(ctx context.Context, actor, id string, write bool) (wire.Access, error) {
	var out wire.Access
	if actor != s.Actor || actor == "" {
		return out, fault.New("operation_not_allowed")
	}
	work, err := s.UploadPreparation(ctx, id)
	if err != nil {
		return out, err
	}
	original := work.Preparation.Fence
	var mutable bool
	err = s.Pool.QueryRow(ctx, `SELECT NOT a.terminal AND a.generation=$4 AND a.memory_generation=$5
        AND m.lifecycle_generation=$5 AND a.state IN ('AWAITING_UPLOAD','VERIFYING','PROCESSING','READY','FAILED')
        FROM app.attachment_slots a JOIN app.memories m ON m.id=a.memory_id
        WHERE a.id=$1 AND a.owner_id=$2 AND a.upload_session_id=$3
            AND app.can_edit_memory($6,m) AND m.state IN ('DRAFT','PUBLISHED') AND app.live_subject(m.owner_id)`,
		original.AssetID, original.OwnerID, id, original.AssetGeneration, original.MemoryGeneration, actor).Scan(&mutable)
	if err != nil {
		return out, Translate(err)
	}
	out = wire.Access{Fence: original, Mutable: mutable}
	if write && !mutable {
		return out, fault.New("state_conflict")
	}
	return out, nil
}
