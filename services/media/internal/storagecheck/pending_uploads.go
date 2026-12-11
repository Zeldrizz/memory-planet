package storagecheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

const pendingMemories = `
SELECT a.id::text, a.state, u.preparation,
       NOT a.terminal AND NOT s.tombstoned AND s.state='ACTIVE' AND s.provisioned
       AND a.owner_generation=s.generation AND a.memory_generation=m.lifecycle_generation
       AND m.state IN ('DRAFT','PUBLISHED') AND (u.actor_id IS NOT NULL OR u.preparation ? 'import') AND (
           (a.state='AWAITING_UPLOAD' AND u.state='BOUND')
           OR (a.state='RESERVED' AND u.state='PENDING' AND (
                SELECT count(*) FROM app.jobs j
                WHERE j.owner_id=a.owner_id AND j.kind='UPLOAD_SAGA' AND j.aggregate_type='upload_saga'
                  AND j.aggregate_id=u.id AND j.aggregate_generation=a.generation
                  AND j.state IN ('PENDING','RETRY_WAIT') AND j.attempt_count<j.max_attempts
           )=1)
       ) AND u.preparation->'fence'=jsonb_build_object(
           'asset_id',a.id,'upload_id',u.id,'memory_id',a.memory_id,'owner_id',a.owner_id,
           'asset_generation',a.generation,'memory_generation',a.memory_generation,
           'owner_generation',a.owner_generation,'recovery_epoch',$2::uuid
       )
FROM app.attachment_slots a
JOIN app.subjects s ON s.id=a.owner_id
JOIN app.memories m ON m.id=a.memory_id AND m.owner_id=a.owner_id
LEFT JOIN app.upload_sagas u ON u.id=a.upload_session_id AND u.owner_id=a.owner_id AND u.asset_id=a.id
WHERE runtime.owner_bucket(a.owner_id)=ANY($1::int[]) AND a.state IN ('RESERVED','AWAITING_UPLOAD')
ORDER BY a.id`

const pendingMedia = `
SELECT a.id::text, coalesce(u.state,''), coalesce(b.object_key,''), coalesce(u.storage_id,''),
       coalesce(u.expected_bytes,0), coalesce(u.expected_sha256,''),
       coalesce(u.part_size,0), coalesce(u.part_count,0), u.preparation, u.preparation_hash,
       coalesce(u.finalize_manifest_hash,''),coalesce(u.reservation_bytes,0),
       NOT q.tombstoned AND q.generation=a.owner_generation AND a.recovery_epoch=$2
       AND a.manifest_id IS NULL AND NOT a.original_available AND b.recovery_epoch=$2 AND b.state='RESERVED' AND b.purpose='ORIGINAL'
       AND b.expected_bytes=u.expected_bytes AND a.kind=u.preparation->>'kind'
       AND NOT u.reservation_settled AND q.reserved_bytes>=u.reservation_bytes
       AND u.preparation->'fence'=jsonb_build_object(
           'asset_id',a.id,'upload_id',u.id,'memory_id',a.memory_id,'owner_id',a.owner_id,
           'asset_generation',a.generation,'memory_generation',a.memory_generation,
           'owner_generation',a.owner_generation,'recovery_epoch',$2::uuid
       ) AND (
         (u.preparation ? 'import' AND u.state='FINALIZING' AND EXISTS(
             SELECT FROM app.import_budget_files f JOIN app.import_item_budgets i USING(workflow_id,item_key)
             JOIN app.archive_workflows w ON w.id=f.workflow_id
             WHERE f.upload_id=u.id AND i.owner_id=u.owner_id AND w.owner_id=u.owner_id
               AND w.recovery_epoch=$2 AND w.kind='IMPORT' AND NOT w.released AND w.state IN ('ACTIVE','RETAINED')
               AND NOT i.closed AND f.reservation_bytes=u.reservation_bytes
         ))
         OR (NOT (u.preparation ? 'import') AND (u.state='UPLOADING' OR (
           SELECT count(*) FROM app.jobs j
           WHERE j.owner_id=u.owner_id AND j.aggregate_type='upload' AND j.aggregate_id=u.id
               AND j.aggregate_generation=u.generation
               AND j.kind=CASE WHEN u.state='INITIALIZING' THEN 'UPLOAD_INIT' WHEN u.state='FINALIZING' THEN 'UPLOAD_COMPLETE' END
               AND j.state IN ('PENDING','RETRY_WAIT') AND j.attempt_count<j.max_attempts
               AND j.available_at>=coalesce((
                   SELECT max(w.not_before) FROM app.storage_writes w
                   WHERE w.blob_id=u.blob_id AND w.state<>'SETTLED'
               ),'-infinity'::timestamptz)
         )=1))
       ),
       coalesce((SELECT jsonb_agg(jsonb_build_object('part_number',p.part_number,'bytes',p.expected_bytes,
           'sha256',p.expected_sha256,'etag',p.reported_etag) ORDER BY p.part_number)
           FROM app.upload_parts p WHERE p.upload_id=u.id),'[]'::jsonb)
FROM app.physical_assets a
JOIN app.storage_accounts q ON q.owner_id=a.owner_id
LEFT JOIN app.upload_sessions u ON u.id=a.upload_id AND u.asset_id=a.id AND u.owner_id=a.owner_id
    AND u.archive_workflow_id IS NULL
LEFT JOIN app.blob_objects b ON b.id=u.blob_id AND b.id=a.original_blob_id AND b.asset_id=a.id AND b.owner_id=a.owner_id
WHERE runtime.owner_bucket(a.owner_id)=ANY($1::int[]) AND a.state='AWAITING_UPLOAD'
ORDER BY a.id`

type pendingTransfer struct {
	asset       string
	upload      processing.Upload
	preparation *wire.Preparation
	fingerprint []byte
	manifest    string
	reserved    int64
	integrity   bool
}

func nextPendingTransfer(rows pgx.Rows) (pendingTransfer, bool, error) {
	var r pendingTransfer
	if !rows.Next() {
		return r, false, rows.Err()
	}
	u := &r.upload
	var integrity *bool
	err := rows.Scan(&r.asset, &u.State, &u.Key, &u.StorageID, &u.Bytes, &u.SHA256,
		&u.PartSize, &u.PartCount, &r.preparation, &r.fingerprint, &r.manifest, &r.reserved, &integrity, &u.Parts)
	r.integrity = integrity != nil && *integrity
	return r, true, err
}

// A logical reservation can precede physical admission. Any Media allocation
// in the cut must have its exact logical saga, never merely a matching owner.
func comparePending(ctx context.Context, memories, media pgx.Tx, buckets []int32, epoch string, store ObjectReader, result *Result) error {
	left, err := memories.Query(ctx, pendingMemories, buckets, epoch)
	if err != nil {
		return errors.New("cannot read staged pending Memories uploads")
	}
	defer left.Close()
	right, err := media.Query(ctx, pendingMedia, buckets, epoch)
	if err != nil {
		return errors.New("cannot read staged pending Media uploads")
	}
	defer right.Close()
	current, found, err := nextPendingTransfer(right)
	if err != nil {
		return errors.New("invalid staged Media transfer row")
	}
	for left.Next() {
		var id, state string
		var p *wire.Preparation
		var integrity *bool
		if left.Scan(&id, &state, &p, &integrity) != nil {
			return errors.New("invalid staged Memories reservation")
		}
		if integrity == nil || !*integrity || p == nil || upload.ValidatePreparation(*p, epoch, wire.MaxBytes) != nil {
			return fmt.Errorf("attachment %s has no resumable Memories upload", id)
		}
		if found && current.asset < id {
			return fmt.Errorf("pending Media attachment %s has no Memories reservation", current.asset)
		}
		if !found || current.asset > id {
			// A bound upload may have progressed to the codec. The attachment
			// comparison must then find its physical row and delivery job.
			if state == "RESERVED" {
				result.PendingUploads++
			}
			continue
		}
		if state == "RESERVED" && current.upload.State == "FINALIZING" && p.Import == nil {
			return fmt.Errorf("unbound upload for attachment %s cannot be finalizing", id)
		}
		if err := current.verify(ctx, *p, store); err != nil {
			return fmt.Errorf("attachment %s: %w", id, err)
		}
		result.PendingUploads++
		current, found, err = nextPendingTransfer(right)
		if err != nil {
			return errors.New("invalid staged Media transfer row")
		}
	}
	if left.Err() != nil {
		return errors.New("pending Memories scan did not complete")
	}
	if found {
		return fmt.Errorf("pending Media attachment %s has no Memories reservation", current.asset)
	}
	return nil
}

func (r pendingTransfer) verify(ctx context.Context, p wire.Preparation, store ObjectReader) error {
	digest := upload.Digest(p)
	if !r.integrity || r.preparation == nil || upload.Digest(*r.preparation) != digest ||
		!bytes.Equal(r.fingerprint, digest[:]) || r.upload.Key == "" || r.upload.Bytes != p.Input.Bytes ||
		(p.Input.SHA256 != "" && p.Input.SHA256 != r.upload.SHA256) {
		return errors.New("staged Media transfer has inconsistent preparation, reservation or job")
	}
	if p.Import != nil {
		if r.reserved != upload.Reservation(p.Input) || r.upload.StorageID != "" ||
			len(r.upload.Parts) != 0 || !upload.ValidHash(r.upload.SHA256) {
			return errors.New("imported file has inconsistent allocated bytes or transfer state")
		}
		return nil
	}
	if r.reserved != r.upload.Bytes {
		return errors.New("pending upload has inconsistent allocated bytes")
	}
	return verifyMultipart(ctx, store, r.upload, r.manifest)
}

func verifyMultipart(ctx context.Context, store ObjectReader, u processing.Upload, manifest string) error {
	if u.State == "INITIALIZING" {
		if u.StorageID != "" || len(u.Parts) != 0 {
			return errors.New("initializing upload already carries a multipart receipt")
		}
		return nil
	}
	if u.State != "UPLOADING" && u.State != "FINALIZING" {
		return errors.New("pending upload has an unsupported Media state")
	}
	finalizing := u.State == "FINALIZING"
	if u.StorageID == "" || u.PartSize < 1 || int64(u.PartCount) != (u.Bytes-1)/u.PartSize+1 {
		return errors.New("pending upload is missing its multipart receipt")
	}
	expected := make(map[int32]blob.Part, len(u.Parts))
	for _, p := range u.Parts {
		_, duplicate := expected[p.Number]
		if duplicate || u.ValidatePart(p) != nil || (finalizing && p.ETag == "") {
			return errors.New("invalid recorded multipart part")
		}
		expected[p.Number] = p
	}
	if finalizing {
		if !upload.ValidHash(u.SHA256) || len(expected) != u.PartCount {
			return errors.New("finalizing upload has no complete manifest")
		}
		raw, err := json.Marshal(processing.Completion{Parts: u.Parts, SHA256: u.SHA256})
		if err != nil {
			return errors.New("cannot encode staged multipart manifest")
		}
		hash := sha256.Sum256(raw)
		if hex.EncodeToString(hash[:]) != manifest {
			return errors.New("finalizing upload has a different manifest fingerprint")
		}
		info, err := store.Head(ctx, u.Key)
		if fault.Code(err) != "resource_not_found" {
			if err != nil || info.Bytes != u.Bytes {
				return errors.New("finalizing object is unavailable or has a different size")
			}
			return verifyObject(ctx, store, u.Key, u.Bytes, u.SHA256, make([]byte, 64<<10))
		}
	}
	actual, err := store.ListParts(ctx, u.Key, u.StorageID)
	if err != nil {
		return errors.New("recorded multipart upload cannot be read from storage")
	}
	if finalizing && len(actual) != len(expected) {
		return errors.New("finalizing multipart is missing recorded parts")
	}
	for _, part := range actual {
		declared, ok := expected[part.Number]
		if !ok || declared.Bytes != part.Bytes || declared.ETag != "" && declared.ETag != part.ETag {
			return errors.New("stored multipart part differs from its declaration")
		}
		delete(expected, part.Number)
	}
	return nil
}
