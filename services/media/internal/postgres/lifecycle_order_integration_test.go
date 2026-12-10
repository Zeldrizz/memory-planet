//go:build integration

package postgres_test

import (
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

// A real SQL publication can finish before Memories accepts file_ready. A
// durable cancellation of that still-unfinished logical slot must remain valid.
func readyLifecycleAsset(t *testing.T, store *postgres.Store) uploads.Preparation {
	t.Helper()
	status := owner(t, store)
	input, job := processingJob(t, store, status, "ATTACHMENT")
	asset, err := store.MediaWork(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.MediaVerified(t.Context(), job, "application/octet-stream", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if err = store.PublishMedia(t.Context(), job, "lifecycle-order-v1", []processing.Variant{{
		ID: uuid.NewString(), BlobID: asset.BlobID, Key: asset.Key, Bytes: asset.Bytes,
		SHA256: asset.SHA256, Role: "DOWNLOAD", Mime: "application/octet-stream",
	}}, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	return input
}

func TestDurableCancellationRemainsApplicableAfterPhysicalReady(t *testing.T) {
	store := fixtureStore(t)
	input := readyLifecycleAsset(t, store)
	action := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: input.Fence}
	receipt, err := store.ApplyAction(t.Context(), action)
	if err != nil || receipt.State != "ACCEPTED" {
		t.Fatal("authoritative logical cancellation rejected after physical processing won the race", receipt.State, err)
	}
	job, err := store.Claim(t.Context(), []string{"ATTACHMENT_CLEANUP"}, "lifecycle-order")
	if err != nil || job == nil {
		t.Fatal("missing cleanup", err)
	}
	plan, err := store.PlanCleanup(t.Context(), *job)
	if err != nil || len(plan.BlobIDs) != 1 {
		t.Fatal("missing cleanup plan", err)
	}
	for _, id := range plan.BlobIDs {
		claim, err := store.ClaimBlobDelete(t.Context(), input.Fence.OwnerID, id)
		if err != nil {
			t.Fatal(err)
		}
		// This repository test supplies a successful external deletion receipt;
		// physical S3 deletion itself is covered by the whole-process fixture.
		if err = store.ConfirmBlobDeleted(t.Context(), claim); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.CompleteCleanup(t.Context(), *job); err != nil {
		t.Fatal(err)
	}
	var committed, reserved int64
	if err = store.Pool.QueryRow(t.Context(), `SELECT committed_bytes,reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, input.Fence.OwnerID).Scan(&committed, &reserved); err != nil || committed != 0 || reserved != 0 {
		t.Fatal("closed logical slot retained quota", committed, reserved, err)
	}
}

func TestFutureAttachmentGenerationIsDeferredRatherThanMarkedObsolete(t *testing.T) {
	store := fixtureStore(t)
	input := readyLifecycleAsset(t, store)
	later := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: input.Fence}
	later.Fence.AssetGeneration++
	later.Fence.MemoryGeneration++
	_, err := store.ApplyAction(t.Context(), later)
	if fault.Code(err) != "dependency_unavailable" {
		t.Fatal("an undelivered predecessor was treated as a completed obsolete operation", err)
	}
	var generation, receipts, jobs int64
	var state string
	if err = store.Pool.QueryRow(t.Context(), `SELECT generation,state FROM app.physical_assets WHERE id=$1`, input.Fence.AssetID).Scan(&generation, &state); err != nil {
		t.Fatal(err)
	}
	if err = store.Pool.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.attachment_actions WHERE id=$1),(SELECT count(*) FROM app.jobs WHERE aggregate_id=$1)`, later.ID).Scan(&receipts, &jobs); err != nil {
		t.Fatal(err)
	}
	if generation != input.Fence.AssetGeneration || state != "READY" || receipts != 0 || jobs != 0 {
		t.Fatal("future action changed current state", generation, state, receipts, jobs)
	}
	// Deliver the earlier durable cancellation, then the same later action.
	cancel := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: input.Fence}
	if _, err = store.ApplyAction(t.Context(), cancel); err != nil {
		t.Fatal(err)
	}
	if got, err := store.ApplyAction(t.Context(), later); err != nil || got.State != "ACCEPTED" {
		t.Fatal("deferred action did not recover after predecessor", got.State, err)
	}
}
