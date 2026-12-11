package storagecheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/processing"
	"memoryplanet/media/internal/upload"
)

const archiveLogical = `
SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,
       w.state,w.phase,w.closed,w.admitted,w.cleanup_complete,w.reservation_bytes,w.output,
       coalesce(s.upload_id::text,''),s.input,s.verified_bytes,s.verified_sha256,
       EXISTS(SELECT FROM app.import_item_files f WHERE f.workflow_id=w.id AND NOT f.stored),
       EXISTS(SELECT FROM app.import_items i WHERE i.workflow_id=w.id AND i.memory_id IS NOT NULL AND i.state<>'APPLIED')
FROM app.workflows w LEFT JOIN app.import_sources s ON s.workflow_id=w.id
WHERE runtime.owner_bucket(w.owner_id)=ANY($1::int[])
ORDER BY w.id`

const archivePhysical = `
SELECT w.id::text,w.owner_id::text,w.kind,w.generation,w.owner_generation,w.recovery_epoch::text,
       w.state,w.released,w.requested_bytes,w.reserved_bytes,
       coalesce(b.id::text,''),coalesce(b.purpose,''),coalesce(b.object_key,''),coalesce(b.state,''),
       coalesce(b.expected_bytes,0),b.actual_bytes,b.sha256,
       coalesce(u.id::text,''),coalesce(u.state,''),coalesce(u.storage_id,''),coalesce(u.expected_bytes,0),
       coalesce(u.expected_sha256,''),coalesce(u.part_size,0),coalesce(u.part_count,0),
       u.preparation,u.preparation_hash,coalesce(u.finalize_manifest_hash,''),
       coalesce((SELECT jsonb_agg(jsonb_build_object('part_number',p.part_number,'bytes',p.expected_bytes,
           'sha256',p.expected_sha256,'etag',p.reported_etag) ORDER BY p.part_number)
           FROM app.upload_parts p WHERE p.upload_id=u.id),'[]'::jsonb),
       EXISTS(SELECT FROM app.archive_writes aw WHERE aw.workflow_id=w.id AND aw.blob_id=b.id),
       EXISTS(SELECT FROM app.import_item_budgets ib WHERE ib.workflow_id=w.id AND NOT ib.closed),
       NOT q.tombstoned AND q.generation=w.owner_generation
         AND (SELECT count(*) FROM app.blob_objects o WHERE o.archive_workflow_id=w.id)<=1
         AND (b.id IS NULL OR (b.owner_id=w.owner_id AND b.recovery_epoch=w.recovery_epoch AND b.health='HEALTHY'))
         AND (u.id IS NULL OR (u.owner_id=w.owner_id AND u.blob_id=b.id AND u.reservation_bytes=0 AND
          (u.state NOT IN ('INITIALIZING','FINALIZING') OR (SELECT count(*) FROM app.jobs j
           WHERE j.owner_id=w.owner_id AND j.aggregate_type='archive_upload' AND j.aggregate_id=u.id
             AND j.aggregate_generation=u.generation
             AND j.kind=CASE WHEN u.state='INITIALIZING' THEN 'UPLOAD_INIT' ELSE 'UPLOAD_COMPLETE' END
             AND j.state IN ('PENDING','RETRY_WAIT') AND j.attempt_count<j.max_attempts
             AND j.available_at>=coalesce((SELECT max(sw.not_before) FROM app.storage_writes sw
               WHERE sw.blob_id=b.id AND sw.state<>'SETTLED'),'-infinity'::timestamptz))=1)))
FROM app.archive_workflows w
JOIN app.storage_accounts q ON q.owner_id=w.owner_id
LEFT JOIN LATERAL (
    SELECT * FROM app.blob_objects WHERE archive_workflow_id=w.id ORDER BY id LIMIT 1
) b ON true
LEFT JOIN app.upload_sessions u ON u.archive_workflow_id=w.id
WHERE runtime.owner_bucket(w.owner_id)=ANY($1::int[])
ORDER BY w.id`

type archiveHistory struct {
	workflow                       wire.Workflow
	state, phase, source           string
	closed, admitted, cleaned      bool
	reserved                       int64
	output                         *wire.Output
	input                          *uploads.Input
	verifiedBytes                  *int64
	verifiedSHA                    *string
	pendingFile, mappedPendingItem bool
}

type archiveStorage struct {
	workflow                        wire.Workflow
	state, blob, purpose, blobState string
	released, writing, itemBudget   bool
	integrity                       *bool
	requested, reserved, expected   int64
	actual                          *int64
	digest                          *string
	upload                          processing.Upload
	preparation                     *wire.ImportSourceRequest
	fingerprint                     []byte
	manifest                        string
}

func readArchiveHistory(row pgx.Rows) (archiveHistory, error) {
	var r archiveHistory
	w := &r.workflow
	err := row.Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch,
		&r.state, &r.phase, &r.closed, &r.admitted, &r.cleaned, &r.reserved, &r.output,
		&r.source, &r.input, &r.verifiedBytes, &r.verifiedSHA, &r.pendingFile, &r.mappedPendingItem)
	return r, err
}

func readArchiveStorage(row pgx.Rows) (archiveStorage, bool, error) {
	var r archiveStorage
	if !row.Next() {
		return r, false, row.Err()
	}
	w, u := &r.workflow, &r.upload
	err := row.Scan(&w.ID, &w.OwnerID, &w.Kind, &w.Generation, &w.OwnerGeneration, &w.RecoveryEpoch, &r.state,
		&r.released, &r.requested, &r.reserved, &r.blob, &r.purpose, &u.Key, &r.blobState, &r.expected, &r.actual, &r.digest,
		&u.ID, &u.State, &u.StorageID, &u.Bytes, &u.SHA256, &u.PartSize, &u.PartCount,
		&r.preparation, &r.fingerprint, &r.manifest, &u.Parts, &r.writing, &r.itemBudget, &r.integrity)
	return r, true, err
}

// VerifyArchives compares Archive's authority and Media's physical admission
// without opening a service login. The regular object scan verifies stored ZIPs.
func VerifyArchives(ctx context.Context, archives, memories, media Target, store ObjectReader) (uint64, error) {
	if archives.Catalogue == nil || media.Catalogue == nil ||
		archives.Catalogue.Service() != "archives" || media.Catalogue.Service() != "media" ||
		archives.Catalogue.Epoch() != media.Catalogue.Epoch() || store == nil {
		return 0, errors.New("closed Archives and Media catalogues in the same epoch and an object reader are required")
	}
	if err := checkPlacement(ctx, archives, "workflows"); err != nil {
		return 0, err
	}
	if err := checkPlacement(ctx, media, "archive_workflows"); err != nil {
		return 0, err
	}
	pairs, buckets := pairBuckets(archives.Catalogue, media.Catalogue)
	var count uint64
	for _, pair := range pairs {
		if err := archives.read(ctx, pair.memories, func(left pgx.Tx, _ []int32) error {
			return media.read(ctx, pair.media, func(right pgx.Tx, _ []int32) error {
				total, err := compareArchives(ctx, left, right, buckets[pair], archives.Catalogue.Epoch(), store)
				count += total
				return err
			})
		}); err != nil {
			return 0, err
		}
	}
	return count, compareExportSnapshots(ctx, archives, memories)
}

func compareArchives(ctx context.Context, logical, physical pgx.Tx, buckets []int32, epoch string, store ObjectReader) (uint64, error) {
	left, err := logical.Query(ctx, archiveLogical, buckets)
	if err != nil {
		return 0, errors.New("cannot read staged Archives operations")
	}
	defer left.Close()
	right, err := physical.Query(ctx, archivePhysical, buckets)
	if err != nil {
		return 0, errors.New("cannot read physical archive admissions")
	}
	defer right.Close()
	got, found, err := readArchiveStorage(right)
	var count uint64
	for left.Next() && err == nil {
		want, readErr := readArchiveHistory(left)
		if readErr != nil {
			return 0, errors.New("invalid staged Archives operation")
		}
		id := want.workflow.ID
		if found && got.workflow.ID < id {
			return 0, fmt.Errorf("Media archive %s is missing from Archives", got.workflow.ID)
		}
		if !found || got.workflow.ID > id {
			if !want.withoutAdmission() {
				return 0, fmt.Errorf("archive %s is missing its Media admission", id)
			}
			count++
			continue
		}
		if err := got.verify(ctx, want, epoch, store); err != nil {
			return 0, fmt.Errorf("archive %s: %w", id, err)
		}
		count++
		got, found, err = readArchiveStorage(right)
	}
	if err != nil || left.Err() != nil {
		return 0, errors.New("archive comparison could not be completed")
	}
	if found {
		return 0, fmt.Errorf("Media archive %s is missing from Archives", got.workflow.ID)
	}
	return count, nil
}

func (r archiveHistory) withoutAdmission() bool {
	if r.closed {
		return !r.admitted
	}
	switch r.phase {
	case "SNAPSHOT", "ESTIMATE", "RESERVE", "IMPORT_RESERVE":
		return !r.admitted
	default:
		return false
	}
}

func (r archiveStorage) verify(ctx context.Context, want archiveHistory, epoch string, store ObjectReader) error {
	w, h := r.workflow, want.workflow
	if w.ID != h.ID || w.OwnerID != h.OwnerID || w.Kind != h.Kind || w.OwnerGeneration != h.OwnerGeneration {
		return errors.New("physical admission has a different owner or kind")
	}
	if want.closed {
		if w.Generation > h.Generation || (want.cleaned && (r.state != "CLOSED" || !r.released)) {
			return errors.New("terminal archive graph has not reached its recorded close state")
		}
		return nil
	}
	if w != h || w.RecoveryEpoch != epoch || r.released || r.state == "CLOSED" || r.integrity == nil ||
		!*r.integrity || r.requested != want.reserved || r.reserved != want.reserved {
		return errors.New("physical archive lineage or reservation differs from Archives")
	}
	if h.Kind == "EXPORT" {
		return r.verifyExport(ctx, want, store)
	}
	return r.verifyImport(ctx, want, store)
}

func (r archiveStorage) verifyExport(ctx context.Context, want archiveHistory, store ObjectReader) error {
	if r.upload.ID != "" || r.blob != "" && r.purpose != "EXPORT" {
		return errors.New("export admission refers to a different object type")
	}
	if want.state == "READY" {
		out := want.output
		if out == nil || !out.Ready || out.ID != r.blob || r.blobState != "AVAILABLE" || r.actual == nil ||
			out.Bytes != *r.actual || out.Bytes != r.expected || r.digest == nil || out.SHA256 != *r.digest {
			return errors.New("published ZIP does not match the retained object")
		}
	}
	if r.writing && r.blobState == "RESERVED" {
		if r.expected < 1 || r.expected > r.reserved || r.digest == nil || !upload.ValidHash(*r.digest) {
			return errors.New("pending ZIP lacks its admitted checksum")
		}
		if err := verifyObject(ctx, store, r.upload.Key, r.expected, *r.digest, make([]byte, 64<<10)); err != nil {
			return fmt.Errorf("unconfirmed archive write: %w", err)
		}
	}
	return nil
}

func (r archiveStorage) verifyImport(ctx context.Context, want archiveHistory, store ObjectReader) error {
	if want.state == "APPLYING" && (want.pendingFile || want.mappedPendingItem || r.itemBudget) {
		return errors.New("partially applied import requires agreement on its item budgets and file continuations")
	}
	u := r.upload
	if u.ID == "" && (want.phase == "IMPORT_RESERVE" || want.phase == "IMPORT_UPLOAD") && !want.admitted && r.blob == "" {
		return nil
	}
	if u.ID == "" || u.ID != want.source || want.input == nil || r.preparation == nil ||
		r.purpose != "IMPORT" || u.Key == "" || r.expected != u.Bytes || u.Bytes != want.input.Bytes {
		return errors.New("import is missing its admitted source upload")
	}
	in := want.input
	q := wire.ImportSourceRequest{Workflow: want.workflow, UploadID: want.source, Filename: in.Filename, Bytes: in.Bytes, MIME: in.MIME, SHA256: in.SHA256}
	raw, err := json.Marshal(q)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(raw)
	if *r.preparation != q || !bytes.Equal(digest[:], r.fingerprint) || (q.SHA256 != "" && u.SHA256 != q.SHA256) {
		return errors.New("import source fingerprint differs from Archives")
	}
	if u.State == "STORED" {
		if r.blobState != "AVAILABLE" || r.actual == nil || *r.actual != u.Bytes ||
			r.digest == nil || *r.digest != u.SHA256 || !upload.ValidHash(u.SHA256) ||
			(want.state != "UPLOADING" && (want.verifiedBytes == nil || want.verifiedSHA == nil ||
				*want.verifiedBytes != u.Bytes || *want.verifiedSHA != u.SHA256)) {
			return errors.New("verified ZIP differs from the accepted import source")
		}
		return nil
	}
	if want.state != "UPLOADING" || r.blobState != "RESERVED" || r.state != "ACTIVE" {
		return errors.New("import needs its verified source before processing")
	}
	return verifyMultipart(ctx, store, u, r.manifest)
}
