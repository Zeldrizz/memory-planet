package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreattachments"
)

func ApplyRestoredAttachmentPurge(ctx context.Context, tx pgx.Tx, p wire.AttachmentPurge) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	repeat, err := restoreattachments.CheckPurge(ctx, tx, stamp, p)
	if err != nil {
		return err
	}
	if err = verifyRestoreAttachmentMetadata(ctx, tx, stamp); err != nil {
		return err
	}
	if repeat {
		return nil
	}
	result := p.Resolution.Result
	raw, err := json.Marshal(result)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(raw)
	_, err = tx.Exec(
		ctx,
		`UPDATE app.attachment_slots SET state='PURGED',terminal=true,descriptor=$2,physical_revision=$3,physical_hash=$4,failure_code=NULL,version=version+1,updated_at=now() WHERE id=$1`,
		result.Fence.AssetID,
		result.Descriptor,
		result.Revision,
		hash[:],
	)
	if err != nil {
		return err
	}
	if err = restoreattachments.SavePurge(ctx, tx, p); err != nil {
		return err
	}
	return verifyRestoreAttachmentMetadata(ctx, tx, stamp)
}

func VerifyRestoredPurgeGraph(
	ctx context.Context,
	tx pgx.Tx,
	peer *wire.AttachmentGraph,
) (wire.AttachmentGraph, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return wire.AttachmentGraph{}, err
	}
	if err = verifyRestoreAttachmentMetadata(ctx, tx, stamp); err != nil {
		return wire.AttachmentGraph{}, err
	}
	return restoreattachments.FinalGraph(ctx, tx, stamp, peer)
}
