package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

func restoreAttachmentContinuation(
	ctx context.Context,
	tx pgx.Tx,
	in wire.LogicalAttachment,
	out wire.AttachmentResolution,
) (string, error) {
	if in.Closed() {
		return "REMOVED", nil
	}
	var state, owner, memory, upload string
	err := tx.QueryRow(ctx, `SELECT state,owner_id::text,memory_id::text,upload_id::text FROM app.restore_transfer_sources
 WHERE restore_id=$1 AND asset_id=$2`, in.Stamp.RestoreID, in.Fence.AssetID).
		Scan(&state, &owner, &memory, &upload)
	if errors.Is(err, pgx.ErrNoRows) {
		var physical bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.physical_assets WHERE id=$1)`, in.Fence.AssetID).
			Scan(&physical); err != nil {
			return "", err
		}
		if !physical && (in.State == "RESERVED" || in.State == "AWAITING_UPLOAD") {
			return "INTERRUPTED", nil
		}
		return "", errors.New("attachment transfer provenance missing")
	}
	if err != nil {
		return "", err
	}
	if owner != in.Fence.OwnerID || memory != in.Fence.MemoryID || upload != in.Fence.UploadID {
		return "", errors.New("attachment transfer provenance mismatch")
	}
	switch state {
	case "CANCELLED", "PURGING", "PURGED":
		return "REMOVED", nil
	case "AWAITING_UPLOAD", "VERIFYING", "PROCESSING", "FAILED", "READY":
	default:
		return "", errors.New("unknown source attachment state")
	}
	if out.Terminal {
		return "INTERRUPTED", nil
	}
	if out.Result.State == "READY" ||
		(out.Result.State == "FAILED" && out.Result.Descriptor.OriginalAvailable) {
		return "RETAINED", nil
	}
	return "", errors.New("unresolved attachment continuation")
}
