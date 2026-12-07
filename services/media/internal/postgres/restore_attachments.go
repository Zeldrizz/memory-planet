package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// ReconcileRestoreAttachment accepts the logical owner's exact closed snapshot.
// It never reads Memories SQL. The response is persisted before leaving Media,
// so a lost pipe response cannot allocate another generation or manifest.
func ReconcileRestoreAttachment(
	ctx context.Context,
	tx pgx.Tx,
	in wire.LogicalAttachment,
) (wire.AttachmentResolution, error) {
	out := wire.AttachmentResolution{Stamp: in.Stamp, RequestDigest: in.Digest()}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	if !in.Valid() || stamp != in.Stamp {
		return out, recovery.ErrFence
	}
	var ready bool
	if err = tx.QueryRow(ctx, `SELECT transfers_reconciled_at IS NOT NULL AND journal_digest=$1
  FROM app.restore_storage WHERE singleton AND restore_id=$2`, stamp.JournalDigest, stamp.RestoreID).Scan(&ready); err != nil {
		return out, err
	}
	if !ready {
		return out, errors.New("Media transfers are not reconciled")
	}
	var previous string
	var raw []byte
	err = tx.QueryRow(ctx, `SELECT request_hash,response FROM app.restore_attachments WHERE restore_id=$1 AND asset_id=$2`, stamp.RestoreID, in.Fence.AssetID).
		Scan(&previous, &raw)
	if err == nil {
		if previous != in.Digest() {
			return out, errors.New("restore attachment request changed")
		}
		err = json.Unmarshal(raw, &out)
		return out, err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	result, terminal, err := restorePhysicalAttachment(ctx, tx, in)
	if err != nil {
		return out, err
	}
	out.Result = result
	out.Terminal = terminal
	out.Continuation, err = restoreAttachmentContinuation(ctx, tx, in, out)
	if err != nil {
		return out, err
	}
	raw, err = json.Marshal(out)
	if err != nil {
		return out, err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_attachments(restore_id,asset_id,request_hash,response) VALUES($1,$2,$3,$4)`,
		stamp.RestoreID,
		in.Fence.AssetID,
		in.Digest(),
		raw,
	)
	return out, err
}

func restorePhysicalAttachment(
	ctx context.Context,
	tx pgx.Tx,
	in wire.LogicalAttachment,
) (attachments.Result, bool, error) {
	out := attachments.Result{
		Fence:       in.Fence,
		Descriptor:  attachments.Descriptor{Variants: []attachments.Variant{}},
		State:       "CANCELLED",
		FailureCode: "processing_interrupted",
		Revision:    in.PhysicalRevision + 1,
	}
	var owner, memory, upload, kind, status, quality string
	var generation, revision, largest, ownerGeneration int64
	var manifest *string
	var original, tombstoned bool
	err := tx.QueryRow(ctx, `SELECT a.owner_id::text,a.memory_id::text,a.upload_id::text,a.kind,a.state,a.generation,a.revision,
  a.manifest_id::text,a.source_quality,a.original_available,q.tombstoned,q.generation,
  greatest(a.generation,coalesce((SELECT max(generation) FROM app.physical_variants WHERE asset_id=a.id),0))
  FROM app.physical_assets a JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1 FOR UPDATE OF a,q`, in.Fence.AssetID).
		Scan(&owner, &memory, &upload, &kind, &status, &generation, &revision, &manifest, &quality, &original, &tombstoned, &ownerGeneration, &largest)
	if errors.Is(err, pgx.ErrNoRows) {
		if in.State != "RESERVED" && in.State != "AWAITING_UPLOAD" && !in.Closed() {
			return out, false, errors.New("stored logical attachment lacks physical metadata")
		}
		out.Fence.AssetGeneration++
		return out, true, nil
	}
	if err != nil {
		return out, false, err
	}
	if owner != in.Fence.OwnerID || memory != in.Fence.MemoryID || upload != in.Fence.UploadID ||
		kind != in.Kind {
		return out, false, errors.New("restore attachment ownership mismatch")
	}
	if in.OriginalForbidden && original {
		return out, false, errors.New("retired original would be restored")
	}
	terminal := in.Closed() || tombstoned || status == "PURGING" || status == "PURGED" ||
		status == "CANCELLED"
	if !terminal && ownerGeneration != in.Fence.OwnerGeneration {
		return out, false, errors.New("restore owner generation mismatch")
	}
	out.Fence.AssetGeneration = max(largest, in.Fence.AssetGeneration) + 1
	out.Revision = max(revision, in.PhysicalRevision) + 1
	if terminal {
		if in.MemoryState == "PURGING" || in.MemoryState == "PURGED" || status == "PURGING" ||
			status == "PURGED" {
			out.State = "PURGING"
		}

		var absent bool
		if err = tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.blob_objects b
 WHERE (b.asset_id=$1 OR b.id=(SELECT original_blob_id FROM app.physical_assets WHERE id=$1)) AND b.state<>'DELETED')`, in.Fence.AssetID).Scan(&absent); err != nil {
			return out, false, err
		}
		if absent {
			out.State = "PURGED"
			out.FailureCode = ""
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.physical_assets SET manifest_id=NULL,metadata='{}',filename='' WHERE id=$1`,
				in.Fence.AssetID,
			); err != nil {
				return out, false, err
			}
		}
	} else {
		if status != "READY" && status != "FAILED" {
			return out, false, errors.New("unreconciled physical transfer state")
		}
		out.State = status
		out.Descriptor.SourceQuality = quality
		out.Descriptor.OriginalAvailable = original
		out.Descriptor.Retryable = original
		if status == "READY" {
			out.FailureCode = ""
		}
		if manifest != nil {
			out.Descriptor.ManifestID = *manifest
			if _, err = tx.Exec(
				ctx,
				`UPDATE app.physical_variants SET generation=$3 WHERE asset_id=$1 AND manifest_id=$2`,
				in.Fence.AssetID,
				*manifest,
				out.Fence.AssetGeneration,
			); err != nil {
				return out, false, err
			}
			out.Descriptor.Variants, err = restoreVariants(ctx, tx, in.Fence.AssetID, *manifest)
			if err != nil {
				return out, false, err
			}
		}
	}
	_, err = tx.Exec(
		ctx,
		`UPDATE app.physical_assets SET generation=$2,revision=$3,state=$4,
  owner_generation=$5,memory_generation=$6,recovery_epoch=$7,original_available=$8,
  failure_code=nullif($9,''),updated_at=now() WHERE id=$1`,
		in.Fence.AssetID,
		out.Fence.AssetGeneration,
		out.Revision,
		out.State,
		in.Fence.OwnerGeneration,
		in.Fence.MemoryGeneration,
		in.Stamp.Epoch,
		out.Descriptor.OriginalAvailable,
		out.FailureCode,
	)
	return out, terminal, err
}

func restoreVariants(ctx context.Context, tx pgx.Tx, asset, manifest string) ([]attachments.Variant, error) {
	out := []attachments.Variant{}
	rows, err := tx.Query(
		ctx,
		`SELECT id::text,blob_id::text,sha256,role,mime,bytes,width,height,metadata_sanitized
 FROM app.physical_variants WHERE asset_id=$1 AND manifest_id=$2 ORDER BY role,id`,
		asset,
		manifest,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var v attachments.Variant
		if err = rows.Scan(
			&v.ID,
			&v.BlobID,
			&v.SHA256,
			&v.Role,
			&v.MIME,
			&v.Bytes,
			&v.Width,
			&v.Height,
			&v.MetadataSanitized,
		); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
