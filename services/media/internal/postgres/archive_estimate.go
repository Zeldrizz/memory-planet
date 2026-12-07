package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

// Estimation never pins or allocates. Only the final reservation admits work;
// a changed source between estimate and snapshot remains subject to that bound.
func (s *Store) EstimateArchive(
	ctx context.Context,
	q wire.EstimateRequest,
	status identity.AccountStatus,
) (wire.Estimate, error) {
	var out wire.Estimate
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	if q.Kind != "EXPORT" || len(q.Slots) > 100 {
		return out, fault.New("invalid_request")
	}
	seen := make(map[string]bool, len(q.Slots))
	for _, f := range q.Slots {
		if f.OwnerID != q.OwnerID || f.OwnerGeneration != q.OwnerGeneration || f.RecoveryEpoch != s.Epoch ||
			!upload.ValidID(
				f.AssetID,
			) || !upload.ValidID(f.MemoryID) || !upload.ValidID(f.UploadID) || seen[f.AssetID] {
			return out, fault.New("invalid_request")
		}
		seen[f.AssetID] = true
	}
	raw, err := json.Marshal(q.Slots)
	if err != nil {
		return out, err
	}
	err = s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockArchiveOwner(ctx, tx, q.Workflow, status, false); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT coalesce(sum(b.actual_bytes),0) FROM
            jsonb_to_recordset($2::jsonb) AS f(asset_id uuid,memory_id uuid,upload_id uuid)
            JOIN app.physical_assets a ON a.id=f.asset_id AND a.memory_id=f.memory_id AND a.upload_id=f.upload_id
            LEFT JOIN app.physical_variants v ON v.id=a.economy_variant_id
            JOIN app.blob_objects b ON b.id=CASE WHEN a.original_available THEN a.original_blob_id ELSE v.blob_id END
            WHERE a.owner_id=$1 AND a.owner_generation=$3 AND a.recovery_epoch=$4
                AND a.state NOT IN('PURGING','PURGED','CANCELLED') AND b.state='AVAILABLE' AND b.sha256 IS NOT NULL
                AND b.actual_bytes IS NOT NULL`, q.OwnerID, raw, q.OwnerGeneration, s.Epoch).Scan(&out.Bytes)
	})
	return out, err
}
