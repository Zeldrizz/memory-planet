//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func TestLargeVideoAdmissionReservesOriginalWithoutGuessedConversionBudget(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	command := quotaAdmission(status.ID, 1, 4<<30, false)
	if _, err := store.ApplyQuota(ctx, command, &status); err != nil {
		t.Fatal(err)
	}

	// Occupy 1.3 GiB using an ordinary admission, without allocating file bytes.
	existing := preparation(store, status, 1391464380)
	if _, err := store.PrepareUpload(ctx, existing, status); err != nil {
		t.Fatal(err)
	}
	video := preparation(store, status, 2461743890)
	video.Kind = "VIDEO"
	video.Input.Filename = "camera.mp4"
	video.Input.MIME = "video/mp4"
	for range 2 {
		if _, err := store.PrepareUpload(ctx, video, status); err != nil {
			t.Fatal("video that fits was rejected", err)
		}
	}
	quota := readQuota(t, store, status)
	if quota.ReservedBytes != existing.Input.Bytes+video.Input.Bytes {
		t.Fatal("admission inflated or duplicated reservations", quota)
	}
	if _, err := store.PrepareUpload(ctx, preparation(store, status, 512<<20), status); fault.Code(err) != "quota_exceeded" {
		t.Fatal("real capacity exhaustion was not enforced", err)
	}
}

func TestMeasuredDerivativesMustFitRemainingQuota(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	_, job := processingJob(t, store, status, "IMAGE")
	if err := store.MediaVerified(ctx, job, "image/png", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	current := readQuota(t, store, status)
	if _, err := store.ApplyQuota(ctx, quotaAdmission(status.ID, current.Version, 256, false), &status); err != nil {
		t.Fatal(err)
	}
	variant := processing.Variant{
		ID: uuid.NewString(), BlobID: uuid.NewString(), Key: "variants/" + uuid.NewString(),
		Role: "DISPLAY", Mime: "image/webp", Bytes: 129, SHA256: strings.Repeat("a", 64), Sanitized: true,
	}
	if err := store.ReserveVariants(ctx, job, []processing.Variant{variant}); fault.Code(err) != "quota_exceeded" {
		t.Fatal("derivative exceeded quota", err)
	}
	if q := readQuota(t, store, status); q.ReservedBytes != 0 || q.CommittedBytes != 128 {
		t.Fatal("failed reservation charged bytes", q)
	}
	variant.Bytes = 128
	if err := store.ReserveVariants(ctx, job, []processing.Variant{variant}); err != nil {
		t.Fatal("exact capacity rejected", err)
	}
	for range 2 {
		if err := store.PublishMedia(ctx, job, "fixture-capacity-v1", []processing.Variant{variant}, map[string]any{}); err != nil {
			t.Fatal(err)
		}
	}
	if q := readQuota(t, store, status); q.ReservedBytes != 0 || q.CommittedBytes != 256 {
		t.Fatal("physical bytes settled incorrectly", q)
	}
}
