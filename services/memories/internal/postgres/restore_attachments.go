package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

func logicalRestoreAttachment(
	ctx context.Context,
	tx pgx.Tx,
	id string,
	stamp wire.Stamp,
) (wire.LogicalAttachment, error) {
	out := wire.LogicalAttachment{Stamp: stamp}
	out.Fence.RecoveryEpoch = stamp.Epoch
	err := tx.QueryRow(ctx, `SELECT a.id::text,a.owner_id::text,a.memory_id::text,coalesce(a.upload_session_id::text,''),
 a.generation,m.lifecycle_generation,s.generation,a.state,a.version,a.physical_revision,a.kind,a.terminal,
 s.tombstoned OR s.state IN ('DELETING','DELETED'),m.state,coalesce(a.descriptor->>'source_quality'='OPTIMIZED',false)
 FROM app.attachment_slots a JOIN app.memories m ON m.id=a.memory_id AND m.owner_id=a.owner_id
 JOIN app.subjects s ON s.id=a.owner_id WHERE a.id=$1 FOR UPDATE OF a,m,s`, id).
		Scan(&out.Fence.AssetID, &out.Fence.OwnerID, &out.Fence.MemoryID, &out.Fence.UploadID, &out.Fence.AssetGeneration,
			&out.Fence.MemoryGeneration, &out.Fence.OwnerGeneration, &out.State, &out.Version, &out.PhysicalRevision, &out.Kind, &out.Terminal,
			&out.OwnerDeleted, &out.MemoryState, &out.OriginalForbidden)
	return out, err
}

// RestoreAttachmentsPage skips only fully acknowledged resolutions. A restart
// begins at the first unresolved UUID; an unacknowledged Media result remains
// replayable with the same logical request hash.
func RestoreAttachmentsPage(ctx context.Context, tx pgx.Tx, after string) (wire.AttachmentPage, error) {
	out := wire.AttachmentPage{Items: []wire.LogicalAttachment{}}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	var stale bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_attachments
  WHERE restore_id=$1 AND response->'stamp'->>'journal_digest' IS DISTINCT FROM $2)`, stamp.RestoreID, stamp.JournalDigest).Scan(&stale); err != nil {
		return out, err
	}
	if stale {
		return out, errors.New("journal advanced after attachment reconciliation; new target required")
	}
	if after != "" {
		id, err := uuid.Parse(after)
		if err != nil || id == uuid.Nil || id.String() != after {
			return out, errors.New("invalid restore cursor")
		}
	}
	rows, err := tx.Query(
		ctx,
		`SELECT id::text FROM app.attachment_slots a WHERE ($1='' OR id>nullif($1,'')::uuid)
 AND NOT EXISTS(SELECT 1 FROM app.restore_attachments r WHERE r.restore_id=$2 AND r.asset_id=a.id)
 ORDER BY id LIMIT 129`,
		after,
		stamp.RestoreID,
	)
	if err != nil {
		return out, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return out, err
	}
	if len(ids) > 128 {
		out.Next = ids[127]
		ids = ids[:128]
	}
	for _, id := range ids {
		item, err := logicalRestoreAttachment(ctx, tx, id, stamp)
		if err != nil {
			return out, err
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

func ApplyRestoreAttachment(ctx context.Context, tx pgx.Tx, in wire.AttachmentResolution) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if in.Stamp != stamp {
		return recovery.ErrFence
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var previous []byte
	err = tx.QueryRow(ctx, `SELECT response FROM app.restore_attachments WHERE restore_id=$1 AND asset_id=$2`, stamp.RestoreID, in.Result.Fence.AssetID).
		Scan(&previous)
	if err == nil {
		var result wire.AttachmentResolution
		if err = json.Unmarshal(previous, &result); err != nil {
			return err
		}
		canonical, _ := json.Marshal(result)
		if !bytes.Equal(raw, canonical) {
			return errors.New("restore resolution changed")
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	logical, err := logicalRestoreAttachment(ctx, tx, in.Result.Fence.AssetID, stamp)
	if err != nil {
		return err
	}
	f := in.Result.Fence
	want := logical.Fence
	if in.RequestDigest != logical.Digest() || f.UploadID != want.UploadID || f.OwnerID != want.OwnerID ||
		f.MemoryID != want.MemoryID || f.OwnerGeneration != want.OwnerGeneration || f.MemoryGeneration != want.MemoryGeneration ||
		f.RecoveryEpoch != stamp.Epoch || f.AssetGeneration <= want.AssetGeneration || in.Result.Revision <= logical.PhysicalRevision ||
		(logical.Closed() && !in.Terminal) || (logical.OriginalForbidden && in.Result.Descriptor.OriginalAvailable) {
		return errors.New("restore attachment resolution binding mismatch")
	}
	switch in.Result.State {
	case "READY", "FAILED":
		if in.Terminal {
			return errors.New("terminal attachment cannot become available")
		}
	case "CANCELLED", "PURGING", "PURGED":
		if !in.Terminal {
			return errors.New("missing negative attachment fence")
		}
	default:
		return errors.New("unreconciled attachment state")
	}
	if in.Result.State == "READY" &&
		(in.Result.Descriptor.ManifestID == "" || len(in.Result.Descriptor.Variants) == 0) {
		return errors.New("READY manifest missing")
	}
	descriptor, err := json.Marshal(in.Result.Descriptor)
	if err != nil {
		return err
	}
	physical, err := json.Marshal(in.Result)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(physical)
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.attachment_slots SET generation=$2,memory_generation=$3,owner_generation=$4,
 state=$5,terminal=$6,physical_revision=$7,physical_hash=$8,descriptor=$9,failure_code=nullif($10,''),version=version+1,updated_at=now()
 WHERE id=$1`,
		f.AssetID,
		f.AssetGeneration,
		f.MemoryGeneration,
		f.OwnerGeneration,
		in.Result.State,
		in.Terminal,
		in.Result.Revision,
		hash[:],
		descriptor,
		in.Result.FailureCode,
	); err != nil {
		return err
	}
	// Preserve the publication invariant without modifying user captions/titles.
	if _, err = tx.Exec(ctx, `UPDATE app.memories m SET state='DRAFT',version=version+1,updated_at=now()
 WHERE id=$1 AND state='PUBLISHED' AND btrim(title)='' AND btrim(body_markdown)=''
 AND NOT EXISTS(SELECT 1 FROM app.attachment_slots a WHERE a.memory_id=m.id AND a.state='READY' AND NOT a.terminal)`, f.MemoryID); err != nil {
		return err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_attachments(restore_id,asset_id,request_hash,response) VALUES($1,$2,$3,$4)`,
		stamp.RestoreID,
		f.AssetID,
		in.RequestDigest,
		raw,
	)
	return err
}
