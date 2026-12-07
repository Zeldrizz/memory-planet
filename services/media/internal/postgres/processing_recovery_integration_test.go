//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func TestExhaustedProcessingConvergesAndRetiresUnpublishedOutputs(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, job := processingJob(t, store, status, "IMAGE")
	if err := store.MediaVerified(ctx, job, "image/png", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	asset, err := store.MediaWork(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	orphan := processing.Variant{
		ID:        uuid.NewString(),
		BlobID:    uuid.NewString(),
		Key:       "variants/" + uuid.NewString(),
		Bytes:     64,
		SHA256:    asset.SHA256,
		Mime:      "image/webp",
		Role:      "DISPLAY",
		Sanitized: true,
	}
	if err = store.ReserveVariants(ctx, job, []processing.Variant{orphan}); err != nil {
		t.Fatal(err)
	}
	if err = store.Fail(ctx, job, "dependency_unavailable", true, time.Second); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.ReconcileFailedMedia(ctx); err != nil {
			t.Fatal(err)
		}
	}
	result, err := store.PhysicalResult(ctx, status.ID, in.Fence.AssetID)
	if err != nil || result.State != "FAILED" || result.FailureCode != "processing_interrupted" ||
		!result.Descriptor.OriginalAvailable {
		t.Fatal("processing stuck after failure", result, err)
	}
	if _, err = store.ClaimBlobDelete(ctx, status.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
		t.Fatal("verified original claimed", err)
	}
	claim, err := store.ClaimBlobDelete(ctx, status.ID, orphan.BlobID)
	if err != nil {
		t.Fatal("abandoned derivative leaked", err)
	}
	if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	var committed, reserved int64
	if err = store.Pool.QueryRow(ctx, `SELECT committed_bytes,reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&committed, &reserved); err != nil ||
		committed != 128 ||
		reserved != 0 {
		t.Fatal("failed processing settlement", committed, reserved, err)
	}
}
