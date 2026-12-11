package storagecheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
         AND m.lifecycle_generation=a.memory_generation AND m.state NOT IN ('PURGING','PURGED')
         AND (reprocess.action IS NULL OR reprocess.receipt IS NOT NULL OR EXISTS(
           SELECT FROM app.jobs j WHERE j.owner_id=a.owner_id AND j.kind='ATTACHMENT_ACTION'
             AND j.aggregate_type='attachment_action' AND j.aggregate_id::text=reprocess.action->>'id'
             AND j.aggregate_generation=a.generation-1 AND j.state IN ('PENDING','RETRY_WAIT')
             AND j.attempt_count<j.max_attempts
         )),
       u.preparation,NULL::bytea,a.physical_hash,false,''::text,0::bigint,''::text,
       reprocess.action,reprocess.receipt,''::text
FROM app.attachment_slots a
JOIN app.subjects s ON s.id=a.owner_id
JOIN app.memories m ON m.owner_id=a.owner_id AND m.id=a.memory_id
LEFT JOIN app.upload_sagas u ON u.id=a.upload_session_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
  AND u.state='BOUND'
LEFT JOIN LATERAL (
  SELECT jsonb_build_object('id',r.id,'kind',r.kind,'fence',r.fence,
           'manifest_id',coalesce(r.manifest_id::text,''),'next_generation',r.next_generation) AS action,r.receipt
  FROM app.attachment_actions r WHERE r.asset_id=a.id AND r.owner_id=a.owner_id
    AND r.kind='REPROCESS' AND r.next_generation=a.generation
) reprocess ON true
WHERE runtime.owner_bucket(a.owner_id)=ANY($1::int[]) AND a.state NOT IN ('CANCELLED','PURGED','RESERVED')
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
         )) AND (
           a.state NOT IN ('VERIFYING','PROCESSING') OR (
             a.manifest_id IS NULL AND a.failure_code IS NULL AND u.state='STORED'
               AND b.asset_id=a.id AND b.owner_id=a.owner_id AND b.recovery_epoch=$2 AND b.health='HEALTHY'
               AND b.purpose='ORIGINAL' AND b.expected_bytes=u.expected_bytes AND b.actual_bytes=u.expected_bytes
               AND (b.state='RESERVED' AND a.state='VERIFYING' AND NOT a.original_available
                 OR b.state='AVAILABLE' AND a.original_available AND b.sha256=u.expected_sha256)
               AND (SELECT count(*) FROM app.jobs j
                 WHERE j.owner_id=a.owner_id AND j.aggregate_type='asset' AND j.aggregate_id=a.id
                   AND j.aggregate_generation=a.generation AND (
                     j.kind='MEDIA_'||a.kind OR (j.kind='MEDIA_PROCESS' AND reprocess.state='ACCEPTED'
                        AND j.dedupe_key='reprocess:'||(reprocess.action->>'id'))
                   )
                   AND j.state IN ('PENDING','RETRY_WAIT') AND j.attempt_count<j.max_attempts)=1
           )
         ), u.preparation, u.preparation_hash, NULL::bytea,
       EXISTS(SELECT FROM app.jobs j WHERE j.owner_id=a.owner_id AND j.aggregate_id=a.id
         AND j.aggregate_type='asset' AND j.kind='ASSET_RESULT' AND j.state IN ('PENDING','RETRY_WAIT')),
       CASE WHEN a.state='VERIFYING' AND b.state='RESERVED' THEN coalesce(b.object_key,'') ELSE '' END,
       CASE WHEN a.state='VERIFYING' AND b.state='RESERVED' THEN coalesce(u.expected_bytes,0) ELSE 0 END,
       CASE WHEN a.state='VERIFYING' AND b.state='RESERVED' THEN coalesce(u.expected_sha256,'') ELSE '' END,
       reprocess.action,NULL::jsonb,coalesce(reprocess.state,'')
FROM app.physical_assets a
JOIN app.storage_accounts q ON q.owner_id=a.owner_id
LEFT JOIN app.upload_sessions u ON u.id=a.upload_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
  AND u.archive_workflow_id IS NULL AND u.preparation ? 'fence'
LEFT JOIN app.blob_objects b ON b.id=a.original_blob_id
LEFT JOIN LATERAL (
  SELECT r.action,r.state FROM app.attachment_actions r
  WHERE r.asset_id=a.id AND r.owner_id=a.owner_id AND r.action->>'kind'='REPROCESS'
    AND r.action->>'next_generation'=a.generation::text AND r.state IN ('ACCEPTED','COMPLETE')
) reprocess ON true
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
WHERE runtime.owner_bucket(a.owner_id)=ANY($1::int[]) AND a.state NOT IN ('CANCELLED','PURGED')
ORDER BY a.id`

type attachment struct {
	id, owner, memory, upload                     string
	state, kind, failure                          string
	generation, ownerGeneration, memoryGeneration int64
	revision                                      int64
	descriptor                                    wire.Descriptor
	preparation                                   *uploadwire.Preparation
	preparationHash, resultHash                   []byte
	delivery                                      bool
	originalKey, originalDigest                   string
	originalSize                                  int64
	integrity                                     bool
	reprocess                                     *wire.Action
	actionReceipt                                 *wire.ActionReceipt
	actionState                                   string
}

func scanAttachment(row pgx.Row) (attachment, error) {
	var a attachment
	err := row.Scan(&a.id, &a.owner, &a.memory, &a.upload, &a.state, &a.kind, &a.generation,
		&a.ownerGeneration, &a.memoryGeneration, &a.revision, &a.failure, &a.descriptor, &a.integrity, &a.preparation, &a.preparationHash, &a.resultHash, &a.delivery,
		&a.originalKey, &a.originalSize, &a.originalDigest, &a.reprocess, &a.actionReceipt, &a.actionState)
	if err != nil {
		return attachment{}, errors.New("invalid staged attachment row")
	}
	switch a.state {
	case "READY", "FAILED", "VERIFYING", "PROCESSING", "AWAITING_UPLOAD":
	default:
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

func compareAttachments(ctx context.Context, memories, media pgx.Tx, buckets []int32, epoch string, store ObjectReader, result *Result) error {
	logical, err := memories.Query(ctx, logicalAttachments, buckets)
	if err != nil {
		return errors.New("cannot read staged Memories attachments")
	}
	defer logical.Close()
	physical, err := media.Query(ctx, physicalAttachments, buckets, epoch)
	if err != nil {
		return errors.New("cannot read staged Media attachments")
	}
	defer physical.Close()
	// Merge by asset ID. comparePending already checked uploads whose
	// physical phase is AWAITING_UPLOAD, including unbound reservations.
	var got attachment
	var hasPhysical bool
	advance := func() error {
		hasPhysical = physical.Next()
		if !hasPhysical {
			return physical.Err()
		}
		var err error
		got, err = scanAttachment(physical)
		return err
	}
	if err := advance(); err != nil {
		return err
	}
	for logical.Next() {
		want, err := scanAttachment(logical)
		if err != nil {
			return err
		}
		for hasPhysical && got.id < want.id && got.state == "AWAITING_UPLOAD" {
			if err := advance(); err != nil {
				return err
			}
		}
		if !hasPhysical || want.id != got.id {
			return fmt.Errorf("staged attachment %s has a missing or mismatched Media row", want.id)
		}
		if got.state == "AWAITING_UPLOAD" && want.state == "AWAITING_UPLOAD" {
			if err := advance(); err != nil {
				return err
			}
			continue
		}
		if !want.integrity || !got.integrity || got.memoryGeneration > want.memoryGeneration {
			return fmt.Errorf("attachment %s has an invalid owner, parent, generation or blob reference", want.id)
		}
		if err := verifyPreparation(want, got, epoch); err != nil {
			return fmt.Errorf("attachment %s: %w", want.id, err)
		}
		processing := got.state == "VERIFYING" || got.state == "PROCESSING"
		if err := reconcileReprocess(&want, &got, epoch); err != nil {
			return fmt.Errorf("attachment %s: %w", got.id, err)
		}
		if err := compareDeliveredState(&want, got, epoch); err != nil {
			return fmt.Errorf("attachment %s: %w", got.id, err)
		}
		if got.originalKey != "" {
			if got.originalSize < 1 || got.originalSize > uploadwire.MaxBytes || !upload.ValidHash(got.originalDigest) {
				return fmt.Errorf("attachment %s has no usable stored original checksum", got.id)
			}
			if err := verifyObject(ctx, store, got.originalKey, got.originalSize, got.originalDigest, make([]byte, 64<<10)); err != nil {
				return fmt.Errorf("stored original for attachment %s: %w", got.id, err)
			}
			if uint64(got.originalSize) > math.MaxUint64-result.Bytes {
				return errors.New("verified byte count overflow")
			}
			result.Objects++
			result.Bytes += uint64(got.originalSize)
		}
		got.preparationHash, want.resultHash = nil, nil
		got.delivery = false
		got.originalKey, got.originalDigest, got.originalSize = "", "", 0
		got.memoryGeneration = want.memoryGeneration
		if !reflect.DeepEqual(got, want) {
			return fmt.Errorf("attachment %s has different reference or descriptor in Memories and Media", want.id)
		}
		result.Attachments++
		if processing {
			result.Processing++
		}
		if err := advance(); err != nil {
			return err
		}
	}
	if logical.Err() != nil {
		return errors.New("logical attachment scan did not complete")
	}
	for hasPhysical {
		if got.state != "AWAITING_UPLOAD" {
			return fmt.Errorf("staged Media attachment %s has no Memories slot", got.id)
		}
		if err := advance(); err != nil {
			return err
		}
	}
	return nil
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

// A pending callback can cover a later physical revision. At the same
// revision it must reproduce the receipt with the renewed epoch.
func compareDeliveredState(want *attachment, got attachment, epoch string) error {
	if !got.delivery {
		return nil
	}
	descriptor := got.descriptor
	if descriptor.Variants == nil {
		descriptor.Variants = []wire.Variant{}
	}
	message := wire.Result{
		Fence: wire.Fence{AssetID: got.id, UploadID: got.upload, MemoryID: got.memory, OwnerID: got.owner,
			AssetGeneration: got.generation, MemoryGeneration: got.memoryGeneration,
			OwnerGeneration: got.ownerGeneration, RecoveryEpoch: epoch},
		Revision: got.revision, State: got.state, Descriptor: descriptor, FailureCode: got.failure,
	}
	if got.revision > want.revision {
		if !message.Follows(want.state) || got.memoryGeneration != want.memoryGeneration ||
			(want.state == "READY" && got.state == "READY" && want.descriptor.ManifestID != got.descriptor.ManifestID) ||
			(want.descriptor.SourceQuality == "OPTIMIZED" && !want.descriptor.OriginalAvailable && got.descriptor.OriginalAvailable) {
			return errors.New("outstanding physical result cannot advance the logical attachment")
		}
		want.state, want.revision, want.failure, want.descriptor = got.state, got.revision, got.failure, got.descriptor
		return nil
	}
	payload, err := json.Marshal(message)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	if !bytes.Equal(want.resultHash, digest[:]) {
		return errors.New("physical callback cannot be replayed against the logical receipt")
	}
	return nil
}
