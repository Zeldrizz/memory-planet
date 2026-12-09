//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestCancellationAdmissionFencesTransferAndRetriesAfterLogicalClose(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	init, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "fixture")
	if err != nil || init == nil {
		t.Fatal(err)
	}
	proof := wire.Access{Fence: in.Fence, Mutable: true}
	action, err := store.BeginCancellation(ctx, status, proof, "cancel")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.UploadInitialized(ctx, *init, "late-multipart"); err == nil {
		t.Fatal("late init accepted")
	}
	if _, err = store.BeginStorageWrite(ctx, *init, "irrelevant"); err == nil {
		t.Fatal("cancelled worker started storage write")
	}
	proof.Mutable = false
	repeated, err := store.BeginCancellation(ctx, status, proof, "cancel-again")
	if err != nil || repeated != action {
		t.Fatal("cancellation lost after logical close", err)
	}
	restored, err := store.Cancellation(ctx, status.ID, action.ID)
	if err != nil || restored != action {
		t.Fatal("durable proof differs", err)
	}
	foreign := owner(t, store)
	if proof, err := store.Cancellation(ctx, foreign.ID, action.ID); fault.Code(err) != "resource_not_found" || proof.ID != "" {
		t.Fatal("same-primary foreign owner received cancellation", proof, err)
	}
	// Admission alone cannot authorize S3 cleanup before logical closure.
	var count int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE kind='ATTACHMENT_CLEANUP'`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("early cleanup", count, err)
	}
	current, err := store.ReadUpload(ctx, status, proof)
	if err != nil || current.State != "ABORTING" {
		t.Fatal(current.State, err)
	}
	assertUsage(t, store, status.ID, 128)
}
func TestCancellationCannotDeleteAlreadyStoredUpload(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, _ := processingJob(t, store, status, "ATTACHMENT")
	if _, err := store.BeginCancellation(
		ctx,
		status,
		wire.Access{Fence: in.Fence, Mutable: true},
		uuid.NewString(),
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("cancel replaced explicit media deletion", err)
	}
}
