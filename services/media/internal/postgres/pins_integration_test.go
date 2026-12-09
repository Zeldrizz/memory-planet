//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func TestGCClaimCannotRacePinOrReuseReleasedWorkflow(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "DETACH", Fence: in.Fence}
	if _, err := store.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	var blobID string
	if err := store.Pool.QueryRow(ctx, `UPDATE app.blob_objects SET state='RETIRED',actual_bytes=128,retirement_id=$2
        WHERE owner_id=$1 RETURNING id::text`, status.ID, action.ID).
		Scan(&blobID); err != nil {
		t.Fatal(err)
	}
	pin := storage.Pin{
		ID:            uuid.NewString(),
		Caller:        "archives",
		OwnerID:       status.ID,
		RecoveryEpoch: store.Epoch,
		BlobIDs:       []string{blobID},
	}
	if err := store.PinBlobs(ctx, pin); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ClaimBlobDelete(ctx, status.ID, blobID); fault.Code(err) != "state_conflict" {
		t.Fatal("GC ignored pin", err)
	}
	if err := store.ReleasePin(ctx, pin); err != nil {
		t.Fatal(err)
	}
	if err := store.PinBlobs(ctx, pin); fault.Code(err) != "state_conflict" {
		t.Fatal("released workflow resurrected pin", err)
	}
	claim, err := store.ClaimBlobDelete(ctx, status.ID, blobID)
	if err != nil {
		t.Fatal(err)
	}
	// Pause the external DELETE after claim, and race a new snapshot request.
	pin.ID = uuid.NewString()
	if err = store.PinBlobs(ctx, pin); fault.Code(err) != "state_conflict" {
		t.Fatal("pin acquired after GC claim", err)
	}
	again, err := store.ClaimBlobDelete(ctx, status.ID, blobID)
	if err != nil || again != claim {
		t.Fatal("retry changed immutable delete claim", err)
	}
	wrong := claim
	wrong.Token = uuid.NewString()
	if err = store.ConfirmBlobDeleted(ctx, wrong); fault.Code(err) != "state_conflict" {
		t.Fatal("wrong lease acknowledged DELETE", err)
	}
	for range 2 {
		if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.PinBlobs(ctx, pin); fault.Code(err) != "state_conflict" {
		t.Fatal("deleted blob pinned", err)
	}
}
func TestPinCancellationBeforeAcquireIsPermanent(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	pin := storage.Pin{
		ID:            uuid.NewString(),
		Caller:        "archives",
		OwnerID:       status.ID,
		RecoveryEpoch: store.Epoch,
		BlobIDs:       []string{uuid.NewString()},
	}
	if err := store.ReleasePin(ctx, pin); err != nil {
		t.Fatal(err)
	}
	if err := store.PinBlobs(ctx, pin); fault.Code(err) != "state_conflict" {
		t.Fatal("late pin resurrected cancelled workflow", err)
	}
}

func TestCleanupSettlesReservationOnceAfterPhysicalConfirmation(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: in.Fence}
	if _, err := store.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	job, err := store.Claim(ctx, []string{"ATTACHMENT_CLEANUP"}, "cleanup-fixture")
	if err != nil || job == nil {
		t.Fatal("cleanup job not persisted", err)
	}
	plan, err := store.PlanCleanup(ctx, *job)
	if err != nil || len(plan.BlobIDs) != 1 {
		t.Fatal("cleanup plan", plan, err)
	}
	if err = store.CompleteCleanup(ctx, *job); fault.Code(err) != "state_conflict" {
		t.Fatal("cleanup completed before physical confirmation", err)
	}
	assertUsage(t, store, status.ID, 128)
	claim, err := store.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.CompleteCleanup(ctx, *job); err != nil {
			t.Fatal(err)
		}
		assertUsage(t, store, status.ID, 0)
	}
	receipt, err := store.ActionReceipt(ctx, action.Fence.OwnerID, action.ID)
	if err != nil || receipt.State != "COMPLETE" {
		t.Fatal("terminal receipt", receipt, err)
	}
	late := preparation(store, status, 128)
	late.Fence = in.Fence
	if _, err = store.PrepareUpload(ctx, late, status); err == nil {
		t.Fatal("purged upload resurrected")
	}
}

func TestAdmittedWritePreventsDeletionUntilSettled(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	job, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "test-writer")
	if err != nil || job == nil {
		t.Fatal("missing writer", err)
	}
	upload, err := store.Upload(ctx, status.ID, in.Fence.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	write, err := store.BeginStorageWrite(ctx, *job, upload.Key)
	if err != nil {
		t.Fatal(err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: in.Fence}
	if _, err = store.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	cleanup, err := store.Claim(ctx, []string{"ATTACHMENT_CLEANUP"}, "test-cleanup")
	if err != nil || cleanup == nil {
		t.Fatal(err)
	}
	plan, err := store.PlanCleanup(ctx, *cleanup)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0]); fault.Code(err) != "state_conflict" {
		t.Fatal("in-flight write ignored", err)
	}
	if _, err = store.BeginStorageWrite(ctx, *job, upload.Key); err == nil {
		t.Fatal("cancelled producer admitted new write")
	}
	if err = store.FinishStorageWrite(ctx, status.ID, write, true); err != nil {
		t.Fatal(err)
	}
	claim, err := store.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	repeated, err := store.RetiredKey(ctx, upload.Key)
	if err != nil || repeated == nil || *repeated != claim {
		t.Fatal("permanent negative claim lost after deletion", repeated, err)
	}
	if unknown, err := store.RetiredKey(ctx, "unknown/not-authorized"); err != nil || unknown != nil {
		t.Fatal("unknown key granted deletion", err)
	}
}
