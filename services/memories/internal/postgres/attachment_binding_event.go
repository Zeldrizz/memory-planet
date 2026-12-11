package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/events"
)

// The caller holds the logical owner/memory/slot locks in the same transaction
// that changes RESERVED to AWAITING_UPLOAD. Retrying an already-bound saga never
// calls this helper, so the committed event identity remains stable.
func appendAttachmentBinding(ctx context.Context, tx pgx.Tx, fence attachments.Fence, version int64) error {
	data, err := json.Marshal(attachments.Binding{AssetID: fence.AssetID, MemoryID: fence.MemoryID, Revision: version})
	if err != nil {
		return err
	}
	return events.Append(ctx, tx, wire.Envelope{
		ID: uuid.NewString(), Type: "memories.attachment.bound.v1", Producer: "memories",
		AggregateType: "attachment", AggregateID: fence.AssetID, AggregateVersion: version,
		Generation: fence.AssetGeneration, OwnerID: fence.OwnerID, RecoveryEpoch: fence.RecoveryEpoch,
		SchemaVersion: 1, OccurredAt: time.Now(), CorrelationID: correlation.From(ctx), Data: data,
	})
}
