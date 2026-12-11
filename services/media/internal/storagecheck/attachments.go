package storagecheck

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/attachments"
	uploadwire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/upload"
)

const logicalAttachments = `
SELECT a.id::text, a.owner_id::text, a.memory_id::text, coalesce(a.upload_session_id::text,''),
       a.state, a.kind, a.generation, a.owner_generation, a.memory_generation, a.physical_revision,
       coalesce(a.failure_code,''), a.descriptor,
       NOT a.terminal AND NOT s.tombstoned AND s.state='ACTIVE' AND s.generation=a.owner_generation
         AND m.lifecycle_generation=a.memory_generation AND m.state NOT IN ('PURGING','PURGED'),
       u.preparation,NULL::bytea
FROM app.attachment_slots a
JOIN app.subjects s ON s.id=a.owner_id
JOIN app.memories m ON m.owner_id=a.owner_id AND m.id=a.memory_id
LEFT JOIN app.upload_sagas u ON u.id=a.upload_session_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
  AND u.state='BOUND' AND NOT (u.preparation ? 'import')
WHERE runtime.owner_bucket(a.owner_id)=ANY($1::int[]) AND a.state NOT IN ('CANCELLED','PURGED','RESERVED','AWAITING_UPLOAD')
ORDER BY a.id`

const physicalAttachments = `
SELECT a.id::text, a.owner_id::text, a.memory_id::text, a.upload_id::text,
       a.state, a.kind, a.generation, a.owner_generation, a.memory_generation, a.revision,
       coalesce(a.failure_code,''),
       jsonb_build_object(
         'manifest_id', coalesce(a.manifest_id::text,''), 'source_quality', a.source_quality,
         'original_available', a.original_available, 'retryable', a.original_available,
         'variants', coalesce(variants.descriptor,'[]'::jsonb)
       ),
       NOT q.tombstoned AND q.generation=a.owner_generation AND a.recovery_epoch=$2
         AND (a.state<>'READY' OR (a.manifest_id IS NOT NULL AND variants.descriptor IS NOT NULL))
         AND NOT coalesce(variants.invalid,false)
         AND (NOT a.original_available OR EXISTS(
           SELECT FROM app.blob_objects b
           WHERE b.id=a.original_blob_id AND b.owner_id=a.owner_id AND b.asset_id=a.id
             AND b.recovery_epoch=$2 AND b.state='AVAILABLE' AND b.health='HEALTHY'
             AND b.actual_bytes IS NOT NULL AND b.sha256 IS NOT NULL
         )), u.preparation, u.preparation_hash
FROM app.physical_assets a
JOIN app.storage_accounts q ON q.owner_id=a.owner_id
LEFT JOIN app.upload_sessions u ON u.id=a.upload_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
  AND u.archive_workflow_id IS NULL AND u.preparation ? 'fence' AND NOT (u.preparation ? 'import')
LEFT JOIN LATERAL (
  SELECT jsonb_agg(jsonb_build_object(
           'id', v.id, 'blob_id', v.blob_id, 'sha256', v.sha256, 'role', v.role, 'mime', v.mime,
           'bytes', v.bytes, 'width', v.width, 'height', v.height, 'metadata_sanitized', v.metadata_sanitized
         ) ORDER BY v.role,v.id) AS descriptor,
         bool_or(
           v.generation<>a.generation OR b.owner_id<>a.owner_id OR b.asset_id IS DISTINCT FROM a.id
           OR b.recovery_epoch<>$2 OR b.state<>'AVAILABLE' OR b.health<>'HEALTHY'
           OR b.actual_bytes IS DISTINCT FROM v.bytes OR b.sha256 IS DISTINCT FROM v.sha256
         ) AS invalid
  FROM app.physical_variants v JOIN app.blob_objects b ON b.id=v.blob_id
  WHERE v.asset_id=a.id AND v.manifest_id=a.manifest_id
) variants ON true
WHERE runtime.owner_bucket(a.owner_id)=ANY($1::int[]) AND a.state NOT IN ('CANCELLED','PURGED','AWAITING_UPLOAD')
ORDER BY a.id`

type attachment struct {
	id, owner, memory, upload                     string
	state, kind, failure                          string
	generation, ownerGeneration, memoryGeneration int64
	revision                                      int64
	descriptor                                    wire.Descriptor
	preparation                                   *uploadwire.Preparation
	preparationHash                               []byte
	integrity                                     bool
}

func scanAttachment(row pgx.Row) (attachment, error) {
	var a attachment
	err := row.Scan(&a.id, &a.owner, &a.memory, &a.upload, &a.state, &a.kind, &a.generation,
		&a.ownerGeneration, &a.memoryGeneration, &a.revision, &a.failure, &a.descriptor, &a.integrity, &a.preparation, &a.preparationHash)
	if err != nil {
		return attachment{}, errors.New("invalid staged attachment row")
	}
	if a.state != "READY" && a.state != "FAILED" {
		return attachment{}, fmt.Errorf("attachment %s is %s and requires reconciliation", a.id, a.state)
	}
	slices.SortFunc(a.descriptor.Variants, func(a, b wire.Variant) int {
		if n := strings.Compare(a.Role, b.Role); n != 0 {
			return n
		}
		return strings.Compare(a.ID, b.ID)
	})
	if len(a.descriptor.Variants) == 0 {
		a.descriptor.Variants = nil
	}
	return a, nil
}

func compareAttachments(ctx context.Context, memories, media pgx.Tx, buckets []int32, epoch string) (uint64, error) {
	logical, err := memories.Query(ctx, logicalAttachments, buckets)
	if err != nil {
		return 0, errors.New("cannot read staged Memories attachments")
	}
	defer logical.Close()
	physical, err := media.Query(ctx, physicalAttachments, buckets, epoch)
	if err != nil {
		return 0, errors.New("cannot read staged Media attachments")
	}
	defer physical.Close()
	var count uint64
	for {
		hasLogical, hasPhysical := logical.Next(), physical.Next()
		if logical.Err() != nil || physical.Err() != nil {
			return 0, errors.New("attachment scan did not complete")
		}
		if !hasLogical && !hasPhysical {
			return count, nil
		}
		if !hasLogical || !hasPhysical {
			return 0, errors.New("staged attachment is missing in Memories or Media")
		}
		want, err := scanAttachment(logical)
		if err != nil {
			return 0, err
		}
		got, err := scanAttachment(physical)
		if err != nil {
			return 0, err
		}
		if want.id != got.id {
			return 0, fmt.Errorf("staged attachment mismatch: Memories %s, Media %s", want.id, got.id)
		}
		if !want.integrity || !got.integrity || got.memoryGeneration > want.memoryGeneration {
			return 0, fmt.Errorf("attachment %s has an invalid owner, parent, generation or blob reference", want.id)
		}
		if err := verifyPreparation(want, got, epoch); err != nil {
			return 0, fmt.Errorf("attachment %s: %w", want.id, err)
		}
		got.preparationHash = nil
		got.memoryGeneration = want.memoryGeneration
		if !reflect.DeepEqual(got, want) {
			return 0, fmt.Errorf("attachment %s has different reference or descriptor in Memories and Media", want.id)
		}
		count++
	}
}

func verifyPreparation(want, got attachment, epoch string) error {
	if want.preparation == nil && got.preparation == nil {
		return nil
	}
	if want.preparation == nil || got.preparation == nil || !reflect.DeepEqual(want.preparation, got.preparation) {
		return errors.New("upload preparation differs between Memories and Media")
	}
	p := *got.preparation
	f := p.Fence
	digest := upload.Digest(p)
	if !bytes.Equal(digest[:], got.preparationHash) || upload.ValidatePreparation(p, epoch, uploadwire.MaxBytes) != nil ||
		f.AssetID != got.id || f.OwnerID != got.owner || f.MemoryID != got.memory || f.UploadID != got.upload ||
		f.AssetGeneration > got.generation || f.MemoryGeneration > want.memoryGeneration ||
		f.OwnerGeneration != got.ownerGeneration {
		return errors.New("invalid staged upload fingerprint or lineage")
	}
	return nil
}
