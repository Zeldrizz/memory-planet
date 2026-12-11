package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreattachments"
)

func RestoreAttachmentPurgesPage(
	ctx context.Context,
	tx pgx.Tx,
	after string,
) (wire.AttachmentPurgePage, error) {
	out := wire.AttachmentPurgePage{Items: []wire.AttachmentResolution{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if after != "" && !discovery.ValidID(after) {
		return out, errors.New("invalid terminal attachment cursor")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	rows, err := tx.Query(
		ctx,
		`SELECT response FROM app.restore_attachments WHERE restore_id=$1 AND response->>'terminal'='true' AND response->'result'->>'state' IN ('CANCELLED','PURGING') AND ($2='' OR asset_id>nullif($2,'')::uuid) ORDER BY asset_id LIMIT 129`,
		stamp.RestoreID,
		after,
	)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var r wire.AttachmentResolution
		if err = rows.Scan(&r); err != nil {
			return out, err
		}
		if len(out.Items) == 128 {
			out.Next = out.Items[127].Result.Fence.AssetID
			break
		}
		out.Items = append(out.Items, r)
	}
	return out, rows.Err()
}

func PurgeRestoredAttachment(
	ctx context.Context,
	tx pgx.Tx,
	p wire.AttachmentPurge,
) (wire.AttachmentPurge, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return p, err
	}
	repeat, err := restoreattachments.CheckPurge(ctx, tx, stamp, p)
	if err != nil {
		return p, err
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return p, err
	}
	f := p.Resolution.Result.Fence
	// No active multipart/write lease survived transfer reconciliation. Every
	// blob for this asset, including retired variants, must have absence evidence.
	var absent bool
	if err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.blob_objects b WHERE (b.asset_id=$1 OR b.id=(SELECT original_blob_id FROM app.physical_assets WHERE id=$1) OR EXISTS(SELECT 1 FROM app.physical_variants v WHERE v.asset_id=$1 AND v.blob_id=b.id)) AND (b.state<>'DELETED' OR b.accounted_bytes<>0))
 AND NOT EXISTS(SELECT 1 FROM app.restore_object_deletions d JOIN app.blob_objects b ON b.id=d.blob_id WHERE b.asset_id=$1 AND d.restore_id=$2 AND d.deleted_at IS NULL)`, f.AssetID, stamp.RestoreID).
		Scan(&absent); err != nil {
		return p, err
	}
	if !absent {
		return p, errors.New("terminal attachment bytes still present")
	}
	if repeat {
		return p, nil
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.physical_assets SET state='PURGED',revision=$2,manifest_id=NULL,metadata='{}',filename='',original_available=false,failure_code=NULL,updated_at=now() WHERE id=$1`,
		f.AssetID,
		p.Resolution.Result.Revision,
	)
	if err != nil {
		return p, err
	}
	if err = restoreattachments.SavePurge(ctx, tx, p); err != nil {
		return p, err
	}
	return p, verifyRestoreAttachmentMetadata(ctx, tx, stamp)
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
