package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

const economyQuery = `SELECT a.id::text,
    CASE WHEN a.economy_variant_id IS NOT NULL THEN 'APPLIED' WHEN r.state='APPLYING' THEN 'PENDING'
        ELSE coalesce(r.state,'AVAILABLE') END,
    coalesce(ob.actual_bytes,0),coalesce(copies.bytes,0),coalesce(v.id::text,''),coalesce(v.mime,''),
    coalesce(v.width,0),coalesce(v.height,0),r.apply_after,
    a.state='READY' AND a.generation=$7 AND $9='READY' AND a.kind<>'ATTACHMENT'
        AND a.original_available AND ob.state='AVAILABLE' AND ob.health='HEALTHY' AND ob.sha256 IS NOT NULL
        AND coalesce(a.metadata->>'economy_safe','false')='true'
        AND v.id IS NOT NULL AND copies.healthy AND copies.bytes>0 AND copies.bytes<ob.actual_bytes
    FROM app.physical_assets a JOIN app.blob_objects ob ON ob.id=a.original_blob_id AND ob.owner_id=a.owner_id AND ob.asset_id=a.id AND ob.recovery_epoch=a.recovery_epoch
    LEFT JOIN LATERAL (SELECT * FROM app.economy_requests WHERE asset_id=a.id ORDER BY created_at DESC,id DESC LIMIT 1) r ON true
    LEFT JOIN app.physical_variants v ON v.asset_id=a.id AND v.manifest_id=a.manifest_id
        AND v.role=CASE WHEN a.kind='IMAGE' THEN 'DISPLAY' ELSE 'PLAYBACK' END AND v.metadata_sanitized
    LEFT JOIN LATERAL (
        SELECT sum(CASE WHEN b.owner_id=a.owner_id AND b.asset_id=a.id AND b.recovery_epoch=a.recovery_epoch THEN b.actual_bytes ELSE 0 END) bytes,
            bool_and(coalesce(b.owner_id=a.owner_id AND b.asset_id=a.id AND b.recovery_epoch=a.recovery_epoch AND b.state='AVAILABLE' AND b.health='HEALTHY' AND b.sha256=mv.sha256 AND b.actual_bytes=mv.bytes AND b.actual_bytes>0 AND mv.metadata_sanitized,false)) healthy
        FROM app.physical_variants mv JOIN app.blob_objects b ON b.id=mv.blob_id
        WHERE mv.asset_id=a.id AND mv.manifest_id=a.manifest_id
    ) copies ON true
    WHERE a.id=$1 AND a.owner_id=$2 AND a.memory_id=$3 AND a.upload_id=$4 AND a.owner_generation=$5
        AND a.recovery_epoch=$6 AND a.generation<=$7 AND a.memory_generation<=$8 AND a.state NOT IN ('PURGING','PURGED','CANCELLED')`

func economySnapshot(ctx context.Context, db Database, query wire.Query) (wire.Preview, bool, error) {
	p := wire.Preview{Version: query.Logical.Version}
	f := query.Logical.Fence
	var eligible *bool
	err := db.QueryRow(ctx, economyQuery, f.AssetID, f.OwnerID, f.MemoryID, f.UploadID, f.OwnerGeneration,
		f.RecoveryEpoch, f.AssetGeneration, f.MemoryGeneration, query.Logical.State).
		Scan(&p.AssetID, &p.State, &p.OriginalBytes, &p.RetainedBytes, &p.VariantID, &p.Mime, &p.Width, &p.Height, &p.ApplyAfter, &eligible)
	if err != nil {
		return p, false, err
	}
	return p, eligible != nil && *eligible, nil
}

func readEconomy(ctx context.Context, db Database, query wire.Query) (wire.Preview, error) {
	preview, suitable, err := economySnapshot(ctx, db, query)
	return economy.Evaluate(preview, suitable), err
}

func (s *Store) EconomyPreview(
	ctx context.Context,
	status identity.AccountStatus,
	query wire.Query,
) (wire.Preview, error) {
	var out wire.Preview
	f := query.Logical.Fence
	if !upload.Active(status, f.OwnerID) || status.Generation != f.OwnerGeneration ||
		f.RecoveryEpoch != s.Epoch ||
		query.Logical.Version < 1 {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockAccount(ctx, tx, status); err != nil {
			return err
		}
		var err error
		out, err = readEconomy(ctx, tx, query)
		return err
	})
	return out, err
}
