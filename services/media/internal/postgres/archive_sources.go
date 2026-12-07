package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

func lockActiveArchive(ctx context.Context, tx pgx.Tx, w wire.Workflow, status identity.AccountStatus) error {
	if err := lockArchiveOwner(ctx, tx, w, status, false); err != nil {
		return err
	}
	receipt, err := archiveReservation(ctx, tx, w.ID)
	if err != nil {
		return err
	}
	if receipt.Workflow != w || receipt.State != "ACTIVE" || receipt.Released {
		return fault.New("state_conflict")
	}
	return nil
}

// ResolveArchiveSource pins one immutable original or the retained optimized
// source. Both acquisition and GC serialize on account -> blob locks.
func (s *Store) ResolveArchiveSource(
	ctx context.Context,
	q wire.SourceRequest,
	status identity.AccountStatus,
) (wire.Source, error) {
	var out wire.Source
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	f := q.Slot.Fence
	if q.Kind != "EXPORT" || f.OwnerID != q.OwnerID || f.OwnerGeneration != q.OwnerGeneration ||
		f.RecoveryEpoch != q.RecoveryEpoch ||
		!upload.ValidID(f.AssetID) ||
		!upload.ValidID(f.MemoryID) ||
		!upload.ValidID(f.UploadID) ||
		f.AssetGeneration < 1 ||
		f.MemoryGeneration < 1 {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, q.Workflow, status); err != nil {
			return err
		}
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT source FROM app.archive_source_pins WHERE workflow_id=$1 AND asset_id=$2`, q.ID, f.AssetID).
			Scan(&raw)
		if err == nil {
			return json.Unmarshal(raw, &out)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out = wire.Source{AssetID: f.AssetID, MemoryID: f.MemoryID}
		var blobID string
		err = tx.QueryRow(ctx, `SELECT b.id::text,b.actual_bytes,b.sha256,coalesce(b.mime,'application/octet-stream'),
                CASE WHEN a.original_available THEN a.filename ELSE a.id::text||CASE b.mime
                    WHEN 'image/webp' THEN '.webp' WHEN 'video/mp4' THEN '.mp4' WHEN 'audio/mpeg' THEN '.mp3'
                    WHEN 'audio/webm' THEN '.weba' ELSE '.m4a' END END,
                CASE WHEN a.original_available THEN a.source_quality ELSE 'OPTIMIZED' END
            FROM app.physical_assets a
            LEFT JOIN app.physical_variants ev ON ev.id=a.economy_variant_id
            JOIN app.blob_objects b ON b.id=CASE WHEN a.original_available THEN a.original_blob_id ELSE ev.blob_id END
            WHERE a.id=$1 AND a.owner_id=$2 AND a.memory_id=$3 AND a.upload_id=$4
                AND a.generation=$5 AND a.memory_generation<=$6 AND a.owner_generation=$7 AND a.recovery_epoch=$8
                AND a.state NOT IN('PURGING','PURGED','CANCELLED') AND b.state='AVAILABLE'
                AND b.sha256 IS NOT NULL AND b.actual_bytes IS NOT NULL AND b.health='HEALTHY' AND b.recovery_epoch=$8
            FOR UPDATE OF a,b`, f.AssetID, f.OwnerID, f.MemoryID, f.UploadID, f.AssetGeneration, f.MemoryGeneration, f.OwnerGeneration, s.Epoch).
			Scan(&blobID, &out.Bytes, &out.SHA256, &out.MIME, &out.Filename, &out.SourceQuality)
		if errors.Is(err, pgx.ErrNoRows) {
			out.Skipped = "original_not_verified"
			return nil
		}
		if err != nil {
			return err
		}
		// A deterministic pin is never reused for a different parent/asset.
		namespace, _ := uuid.Parse(q.ID)
		out.PinID = uuid.NewSHA1(namespace, []byte("export-source:"+f.AssetID)).String()
		raw, err = json.Marshal(out)
		if err != nil {
			return err
		}
		hash := sha256.Sum256(raw)
		tag, err := tx.Exec(
			ctx,
			`INSERT INTO app.pin_workflows(id,caller,owner_id,recovery_epoch,request_hash,state)
            VALUES($1,'archives',$2,$3,$4,'ACTIVE') ON CONFLICT DO NOTHING`,
			out.PinID,
			q.OwnerID,
			s.Epoch,
			hash[:],
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		if _, err = tx.Exec(
			ctx,
			`INSERT INTO app.blob_pins(workflow_id,blob_id) VALUES($1,$2)`,
			out.PinID,
			blobID,
		); err != nil {
			return err
		}
		_, err = tx.Exec(
			ctx,
			`INSERT INTO app.archive_source_pins(workflow_id,pin_id,asset_id,memory_id,blob_id,source)
            VALUES($1,$2,$3,$4,$5,$6)`,
			q.ID,
			out.PinID,
			f.AssetID,
			f.MemoryID,
			blobID,
			raw,
		)
		return err
	})
	return out, err
}

// Only the transport in Media sees the physical key. An earlier stream grant
// does not bypass a local workflow close, pin release or owner tombstone.
func (s *Store) ArchiveSourceContent(
	ctx context.Context,
	q wire.SourceQuery,
	status identity.AccountStatus,
) (archiveio.Content, error) {
	var out archiveio.Content
	if err := archiveio.Validate(q.Workflow, s.Epoch); err != nil {
		return out, err
	}
	if !upload.ValidID(q.PinID) {
		return out, fault.New("invalid_request")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		if err := lockActiveArchive(ctx, tx, q.Workflow, status); err != nil {
			return err
		}
		var raw []byte
		if err := tx.QueryRow(ctx, `SELECT p.source,b.object_key FROM app.archive_source_pins p
            JOIN app.blob_pins bp ON bp.workflow_id=p.pin_id AND bp.blob_id=p.blob_id
            JOIN app.pin_workflows pw ON pw.id=p.pin_id
            JOIN app.blob_objects b ON b.id=p.blob_id
            WHERE p.workflow_id=$1 AND p.pin_id=$2 AND pw.state='ACTIVE' AND b.state IN('AVAILABLE','RETIRED')
                AND b.health='HEALTHY' AND b.recovery_epoch=$3
                AND b.actual_bytes=(p.source->>'bytes')::bigint AND b.sha256=p.source->>'sha256'
            FOR SHARE OF b`, q.ID, q.PinID, s.Epoch).Scan(&raw, &out.Physical.Key); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &out.Source); err != nil {
			return err
		}
		out.Physical.Bytes = out.Source.Bytes
		out.Physical.SHA256 = out.Source.SHA256
		out.Physical.Mime = out.Source.MIME
		out.Physical.Filename = out.Source.Filename
		out.Physical.Attachment = true
		return nil
	})
	return out, err
}
