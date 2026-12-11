package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

func (s *Store) InspectAsset(
	ctx context.Context,
	status identity.AccountStatus,
	f wire.Fence,
) (wire.Inspection, error) {
	var out wire.Inspection
	if status.ID != f.OwnerID || status.State != "ACTIVE" || !status.Provisioned || status.Blocked ||
		status.Generation != f.OwnerGeneration ||
		f.RecoveryEpoch != s.Epoch {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT coalesce((SELECT max(attempt_count) FROM app.jobs WHERE aggregate_id=a.id
                AND kind IN ('MEDIA_IMAGE','MEDIA_AUDIO','MEDIA_VIDEO','MEDIA_ATTACHMENT','MEDIA_PROCESS')),0),
            a.original_available AND a.state NOT IN ('PURGING','PURGED','CANCELLED') AND b.state='AVAILABLE' AND b.sha256 IS NOT NULL,a.metadata
            FROM app.physical_assets a JOIN app.blob_objects b ON b.id=a.original_blob_id AND b.owner_id=a.owner_id AND b.asset_id=a.id AND b.recovery_epoch=a.recovery_epoch
            WHERE a.id=$1 AND a.owner_id=$2 AND a.memory_id=$3 AND a.upload_id=$4 AND a.owner_generation=$5
            AND a.recovery_epoch=$6 AND a.generation<=$7 AND a.memory_generation<=$8`, f.AssetID, f.OwnerID, f.MemoryID, f.UploadID, f.OwnerGeneration, f.RecoveryEpoch, f.AssetGeneration, f.MemoryGeneration).
			Scan(&out.Attempt, &out.OriginalAvailable, &out.Metadata)
	})
	return out, err
}
