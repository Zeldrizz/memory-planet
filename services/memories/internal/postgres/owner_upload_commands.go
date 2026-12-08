package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/uploads"
	"memoryplanet/platform/fault"
)

// The accepted input and effective policy survive a worker restart. A changed
// process configuration cannot silently reinterpret an already bound command.
type ownerUploadData struct {
	Input    wire.Input `json:"input"`
	MaxBytes int64      `json:"max_bytes"`
}

func (d ownerCommandData) validateUpload(scope string) error {
	in := d.Upload
	if d.Kind != "START_UPLOAD" || in == nil || !canonicalID(d.ID) || d.Version != 0 ||
		d.Input != nil || len(d.Patch) != 0 || d.Action != "" || d.Media != nil || d.Library != nil ||
		in.MaxBytes < 1 || in.MaxBytes > wire.MaxBytes || scope != "POST /api/v1/memories/"+d.ID+"/uploads" {
		return fault.New("invalid_request")
	}
	normalized := in.Input
	if err := uploads.Validate(&normalized, in.MaxBytes); err != nil {
		return err
	}
	if normalized != in.Input {
		return fault.New("invalid_request")
	}
	return nil
}

func (r *RoutedCommands) StartUpload(ctx context.Context, snapshot access.Snapshot, owner string, c memory.Command,
	memoryID string, input wire.Input, maximum int64) (memory.Mutation, error) {
	if maximum <= 0 || maximum > wire.MaxBytes {
		maximum = wire.MaxBytes
	}
	if err := uploads.Validate(&input, maximum); err != nil {
		return memory.Mutation{}, err
	}
	return r.mutate(ctx, snapshot, owner, c, ownerCommandData{Kind: "START_UPLOAD", ID: memoryID,
		Upload: &ownerUploadData{Input: input, MaxBytes: maximum}})
}

// A historical album edge to a different owner is not a local editing grant.
// Such data must be repaired before it can admit a routed upload.
func requireOwnedUploadGraph(ctx context.Context, db Database, owner, memoryID string) error {
	var valid bool
	err := db.QueryRow(ctx, `SELECT NOT EXISTS (
    SELECT 1 FROM app.collection_memories cm JOIN app.collections c ON c.id=cm.collection_id
    WHERE cm.memory_id=$1 AND (cm.owner_id<>$2::uuid OR c.owner_id<>$2::uuid)
)`, memoryID, owner).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fault.New("dependency_unavailable")
	}
	return nil
}

func (d ownerCommandData) checkUploadResult(ctx context.Context, tx pgx.Tx, w ownerCommandWorkflow, result memory.Mutation) error {
	if result.Status != 201 || !result.Pending || result.OperationID != "" {
		return fault.New("state_conflict")
	}
	var valid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM app.upload_sagas s JOIN app.attachment_slots a ON a.id=s.asset_id
    WHERE s.id=$1 AND s.owner_id=$2 AND s.actor_id=$3 AND a.owner_id=$2
        AND a.memory_id=$4 AND a.upload_session_id=s.id AND s.state='PENDING'
        AND a.state='RESERVED' AND NOT a.terminal
        AND s.preparation->'fence'->>'owner_id'=$2::text
        AND s.preparation->'fence'->>'memory_id'=$4::text
        AND s.preparation->'fence'->>'upload_id'=s.id::text
)`, result.ID, w.target, w.actor, d.ID).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fault.New("state_conflict")
	}
	return nil
}
