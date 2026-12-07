//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

func processingJob(
	t *testing.T,
	store *postgres.Store,
	status identity.AccountStatus,
	kind string,
) (uploads.Preparation, jobs.Job) {
	t.Helper()
	ctx := context.Background()
	in := preparation(store, status, 128)
	in.Kind = kind
	if kind == "IMAGE" {
		in.Input.Filename = "fixture.png"
		in.Input.MIME = "image/png"
	}
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	init, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "test-transfer")
	if err != nil || init == nil {
		t.Fatal("missing init", err)
	}
	if err = store.UploadInitialized(ctx, *init, "fixture-multipart"); err != nil {
		t.Fatal(err)
	}
	if err = store.Finish(ctx, *init, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("synthetic bytes"))
	part := blob.Part{Number: 1, Bytes: 128, SHA256: hex.EncodeToString(hash[:]), ETag: `"fixture"`}
	proof := uploads.Access{Fence: in.Fence, Mutable: true}
	if _, err = store.DeclareParts(ctx, status, proof, []blob.Part{part}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CompleteUpload(
		ctx,
		status,
		proof,
		processing.Completion{
			IdempotencyKey: uuid.NewString(),
			Parts:          []blob.Part{part},
			SHA256:         part.SHA256,
		},
	); err != nil {
		t.Fatal(err)
	}
	complete, err := store.Claim(ctx, []string{"UPLOAD_COMPLETE"}, "test-transfer")
	if err != nil || complete == nil {
		t.Fatal("missing completion", err)
	}
	if err = store.UploadStored(ctx, *complete); err != nil {
		t.Fatal(err)
	}
	if err = store.Finish(ctx, *complete, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	process, err := store.Claim(ctx, []string{"MEDIA_" + kind}, "test-codec")
	if err != nil || process == nil {
		t.Fatal("missing codec job", err)
	}
	return in, *process
}

func TestProcessingPublishesOnceAndChargesPhysicalBytes(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, job := processingJob(t, store, status, "ATTACHMENT")
	before, err := store.PhysicalResult(ctx, status.ID, in.Fence.AssetID)
	if err != nil || before.State != "VERIFYING" || before.Descriptor.OriginalAvailable {
		t.Fatal("unverified original exposed", before, err)
	}
	asset, err := store.MediaWork(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.MediaVerified(ctx, job, "text/plain", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	variants := []processing.Variant{
		{
			ID:     uuid.NewString(),
			BlobID: asset.BlobID,
			Key:    asset.Key,
			Bytes:  asset.Bytes,
			SHA256: asset.SHA256,
			Role:   "DOWNLOAD",
			Mime:   "application/octet-stream",
		},
	}
	for range 2 {
		if err = store.PublishMedia(ctx, job, "fixture-v1", variants, map[string]any{}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := store.PhysicalResult(ctx, status.ID, asset.ID)
	if err != nil || result.State != "READY" || result.Fence != in.Fence ||
		len(result.Descriptor.Variants) != 1 ||
		!result.Descriptor.OriginalAvailable {
		t.Fatal("incorrect ready outcome", result, err)
	}
	var reserved, committed int64
	if err = store.Pool.QueryRow(ctx, `SELECT reserved_bytes,committed_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&reserved, &committed); err != nil {
		t.Fatal(err)
	}
	if reserved != 0 || committed != asset.Bytes {
		t.Fatal("settlement counted twice", reserved, committed)
	}
	var pending int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM runtime.outbox WHERE convert_from(envelope,'UTF8')::jsonb->>'aggregate_id'=$1`, asset.ID).
		Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 3 {
		t.Fatal("each committed state must have exactly one outbox result", pending)
	}
	stale := job
	stale.LeaseToken = uuid.NewString()
	if err = store.FailMedia(ctx, stale, "late_failure", true); fault.Code(err) != "state_conflict" {
		t.Fatal("stale lease modified READY", err)
	}
}

func TestDeletionCollectsUnpublishedOutputsAndRejectsLateCodec(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, job := processingJob(t, store, status, "IMAGE")
	if err := store.MediaVerified(ctx, job, "image/png", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("fixture derivative"))
	variant := processing.Variant{
		ID:        uuid.NewString(),
		BlobID:    uuid.NewString(),
		Key:       "variants/" + uuid.NewString(),
		Bytes:     64,
		SHA256:    hex.EncodeToString(hash[:]),
		Role:      "DISPLAY",
		Mime:      "image/webp",
		Sanitized: true,
	}
	if err := store.ReserveVariants(ctx, job, []processing.Variant{variant}); err != nil {
		t.Fatal(err)
	}
	// The PUT may succeed and its producer die before committing a manifest.
	action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: in.Fence}
	if _, err := store.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	if err := store.PublishMedia(
		ctx,
		job,
		"fixture-v1",
		[]processing.Variant{variant},
		map[string]any{},
	); err == nil {
		t.Fatal("late codec resurrected asset")
	}
	cleanup, err := store.Claim(ctx, []string{"ATTACHMENT_CLEANUP"}, "test-cleanup")
	if err != nil || cleanup == nil {
		t.Fatal("missing cleanup", err)
	}
	plan, err := store.PlanCleanup(ctx, *cleanup)
	if err != nil || len(plan.BlobIDs) != 2 {
		t.Fatal("unpublished allocation omitted from cleanup", plan, err)
	}
	for _, id := range plan.BlobIDs {
		claim, err := store.ClaimBlobDelete(ctx, status.ID, id)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.CompleteCleanup(ctx, *cleanup); err != nil {
		t.Fatal(err)
	}
	assertUsage(t, store, status.ID, 0)
}

func TestFailedGenerationCannotBeRevivedByCodecRetry(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, job := processingJob(t, store, status, "ATTACHMENT")
	if err := store.FailMedia(ctx, job, "original_integrity_mismatch", false); err != nil {
		t.Fatal(err)
	}
	if err := store.MediaVerified(ctx, job, "text/plain", nil); fault.Code(err) != "state_conflict" {
		t.Fatal("failed generation revived", err)
	}
	result, err := store.PhysicalResult(ctx, status.ID, in.Fence.AssetID)
	if err != nil || result.State != "FAILED" || result.Descriptor.OriginalAvailable {
		t.Fatal("invalid integrity outcome", result, err)
	}
	for range 2 {
		if err = store.ReconcileUploads(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var raw []byte
	if err = store.Pool.QueryRow(ctx, `SELECT action FROM app.upload_cancellations WHERE upload_id=$1`, in.Fence.UploadID).
		Scan(&raw); err != nil {
		t.Fatal("unverified stored file leaked", err)
	}
	var action attachments.Action
	if err = json.Unmarshal(
		raw,
		&action,
	); err != nil || action.Reason != "REJECTED" ||
		action.Fence != in.Fence {
		t.Fatal("wrong rejected-file cleanup", action, err)
	}

}

func TestSuccessfulManifestRetiresUnpublishedVariantsWithoutTouchingOriginal(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	_, job := processingJob(t, store, status, "IMAGE")
	if err := store.MediaVerified(ctx, job, "image/png", nil); err != nil {
		t.Fatal(err)
	}
	variant := func() processing.Variant {
		hash := sha256.Sum256([]byte(uuid.NewString()))
		return processing.Variant{
			ID:        uuid.NewString(),
			BlobID:    uuid.NewString(),
			Key:       "variants/" + uuid.NewString(),
			Bytes:     64,
			SHA256:    hex.EncodeToString(hash[:]),
			Role:      "DISPLAY",
			Mime:      "image/webp",
			Sanitized: true,
		}
	}
	abandoned, current := variant(), variant()
	for _, v := range []processing.Variant{abandoned, current} {
		if err := store.ReserveVariants(ctx, job, []processing.Variant{v}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.PublishMedia(ctx, job, "fixture-v1", []processing.Variant{current}, nil); err != nil {
		t.Fatal(err)
	}
	q := readQuota(t, store, status)
	if q.CommittedBytes != 256 || q.ReservedBytes != 0 {
		t.Fatal("pending allocation unaccounted before GC", q)
	}
	asset, err := store.MediaWork(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if claim, err := store.RetiredKey(ctx, asset.Key); err != nil || claim != nil {
		t.Fatal("codec retirement authorized original deletion", err)
	}
	if claim, err := store.RetiredKey(ctx, current.Key); err != nil || claim != nil {
		t.Fatal("current manifest authorized deletion", err)
	}
	claim, err := store.RetiredKey(ctx, abandoned.Key)
	if err != nil || claim == nil {
		t.Fatal("unpublished allocation not collectible", err)
	}
	if err = store.ConfirmBlobDeleted(ctx, *claim); err != nil {
		t.Fatal(err)
	}
	q = readQuota(t, store, status)
	if q.CommittedBytes != 192 || q.ReservedBytes != 0 {
		t.Fatal("GC did not release exact obsolete bytes", q)
	}
}
