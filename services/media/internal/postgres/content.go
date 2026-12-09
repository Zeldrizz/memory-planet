package postgres

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

// Content checks the current physical generation after a fresh Memories ACL
// decision. Neither a public variant ID nor an ETag is an access capability.
func (s *Store) Content(ctx context.Context, permission wire.Permission) (processing.Content, error) {
	var out processing.Content
	f := permission.Fence
	if f.RecoveryEpoch != s.Epoch {
		return out, fault.New("resource_not_found")
	}
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var original, state string
		var manifest *string
		var available bool
		if err := tx.QueryRow(ctx, `SELECT a.original_blob_id::text,a.state,a.manifest_id::text,a.original_available
            FROM app.physical_assets a JOIN app.storage_accounts q ON q.owner_id=a.owner_id
            WHERE a.id=$1 AND a.owner_id=$2 AND a.memory_id=$3 AND a.upload_id=$4 AND a.generation=$5
                AND a.memory_generation<=$6 AND a.owner_generation=$7 AND a.recovery_epoch=$8
                AND NOT q.tombstoned AND q.generation=a.owner_generation
                AND a.state NOT IN ('PURGING','PURGED','CANCELLED') FOR SHARE OF a,q`,
			f.AssetID, f.OwnerID, f.MemoryID, f.UploadID, f.AssetGeneration, f.MemoryGeneration, f.OwnerGeneration, s.Epoch).
			Scan(&original, &state, &manifest, &available); err != nil {
			return err
		}
		out.Filename = permission.Filename
		if permission.Variant == nil {
			if !permission.Owner || !available {
				return fault.New("resource_not_found")
			}
			out.Attachment = true
			return tx.QueryRow(ctx, `SELECT object_key,coalesce(mime,'application/octet-stream'),sha256,actual_bytes
                FROM app.blob_objects WHERE id=$1 AND state='AVAILABLE' AND sha256 IS NOT NULL AND actual_bytes IS NOT NULL
                AND recovery_epoch=$2 AND owner_id=$3 AND asset_id=$4 FOR SHARE`, original, s.Epoch, f.OwnerID, f.AssetID).
				Scan(&out.Key, &out.Mime, &out.SHA256, &out.Bytes)
		}
		v := permission.Variant
		if state != "READY" || manifest == nil || *manifest != permission.ManifestID {
			return fault.New("resource_not_found")
		}
		err := tx.QueryRow(ctx, `SELECT b.object_key,v.mime,b.sha256,b.actual_bytes,v.role='DOWNLOAD'
            FROM app.physical_variants v JOIN app.blob_objects b ON b.id=v.blob_id JOIN app.physical_assets a ON a.id=v.asset_id
            WHERE v.id=$1 AND v.asset_id=$2 AND v.generation=$3 AND v.manifest_id=$4 AND v.blob_id=$5
                AND v.sha256=$6 AND b.sha256=v.sha256 AND b.actual_bytes=v.bytes AND v.bytes=$7 AND b.state='AVAILABLE'
                AND b.recovery_epoch=$8 AND b.owner_id=$10 AND b.asset_id=$2 AND ($9 OR v.metadata_sanitized OR (a.kind='ATTACHMENT' AND v.role='DOWNLOAD'))
            FOR SHARE OF v,b`, v.ID, f.AssetID, f.AssetGeneration, permission.ManifestID, v.BlobID, v.SHA256, v.Bytes, s.Epoch, permission.Owner, f.OwnerID).
			Scan(&out.Key, &out.Mime, &out.SHA256, &out.Bytes, &out.Attachment)
		return err
	})
	if err == nil && permission.Variant != nil && !out.Attachment {
		extension := map[string]string{"image/webp": ".webp", "video/mp4": ".mp4", "audio/webm": ".weba", "audio/mpeg": ".mp3", "audio/mp4": ".m4a"}[out.Mime]
		if extension != "" {
			out.Filename = strings.TrimSuffix(out.Filename, filepath.Ext(out.Filename)) + extension
		}
	}
	return out, err
}
