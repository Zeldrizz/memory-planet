//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func TestAccountDeletionWaitsForProofPinsAndPhysicalReceipts(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	active := owner(t, store)
	in, codec := processingJob(t, store, active, "IMAGE")
	if err := store.MediaVerified(ctx, codec, "image/png", map[string]any{"private": "GPS"}); err != nil {
		t.Fatal(err)
	}
	asset, err := store.MediaWork(ctx, codec)
	if err != nil {
		t.Fatal(err)
	}
	pin := storage.Pin{
		ID:            uuid.NewString(),
		Caller:        "archives",
		OwnerID:       active.ID,
		RecoveryEpoch: store.Epoch,
		BlobIDs:       []string{asset.BlobID},
	}
	if err = store.PinBlobs(ctx, pin); err != nil {
		t.Fatal(err)
	}
	// Include a second partially uploaded asset whose bytes remain reserved.
	pending := preparation(store, active, 128)
	if _, err = store.PrepareUpload(ctx, pending, active); err != nil {
		t.Fatal(err)
	}
	status := active
	status.State = "DELETING"
	status.Generation++
	status.Version++
	command := wire.DeleteCommand{
		WorkflowID:    uuid.NewString(),
		OwnerID:       status.ID,
		Generation:    status.Generation,
		RecoveryEpoch: store.Epoch,
	}
	for range 2 {
		receipt, err := store.FenceAccount(ctx, command, status)
		if err != nil || !receipt.Fenced || receipt.Complete {
			t.Fatal("incorrect fence", receipt, err)
		}
	}
	if _, err = store.PrepareUpload(
		ctx,
		preparation(store, active, 64),
		active,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("late upload revived account", err)
	}
	if err = store.MediaVerified(ctx, codec, "image/png", nil); err == nil {
		t.Fatal("late codec revived account")
	}
	if _, err = store.ApplyAction(
		ctx,
		attachments.Action{
			ID:             uuid.NewString(),
			Kind:           "REPROCESS",
			Fence:          in.Fence,
			NextGeneration: in.Fence.AssetGeneration + 1,
		},
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("reprocess ignored tombstone", err)
	}
	if _, err = store.ClaimBlobDelete(ctx, status.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
		t.Fatal("deleted without durable proof", err)
	}
	job, err := store.Claim(ctx, []string{"ACCOUNT_CLEANUP"}, "test-account")
	if err != nil || job != nil {
		t.Fatal("cleanup admitted before journal", err)
	}
	proof := wire.DeleteProof{Command: command, JournalReference: strings.Repeat("a", 64)}
	for range 2 {
		if err = store.AdmitAccountCleanup(ctx, proof); err != nil {
			t.Fatal(err)
		}
	}
	wrong := proof
	wrong.JournalReference = strings.Repeat("b", 64)
	if err = store.AdmitAccountCleanup(ctx, wrong); fault.Code(err) != "state_conflict" {
		t.Fatal("journal binding mutable", err)
	}
	job, err = store.Claim(ctx, []string{"ACCOUNT_CLEANUP"}, "test-account")
	if err != nil || job == nil {
		t.Fatal("cleanup missing", err)
	}
	plan, err := store.PlanAccountCleanup(ctx, *job)
	if err != nil || len(plan.Blobs) != 2 {
		t.Fatal("incomplete cleanup plan", plan, err)
	}
	if _, err = store.ClaimBlobDelete(ctx, status.ID, asset.BlobID); fault.Code(err) != "state_conflict" {
		t.Fatal("pin bypassed", err)
	}
	if complete, err := store.FinishAccountCleanup(ctx, *job); err != nil || complete {
		t.Fatal("completed before physical receipts", err)
	}
	if err = store.ReleasePin(ctx, pin); err != nil {
		t.Fatal(err)
	}
	var reservedBefore, reservedAfter int64
	if err = store.Pool.QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&reservedBefore); err != nil {
		t.Fatal(err)
	}
	for _, b := range plan.Blobs {
		claim, err := store.ClaimBlobDelete(ctx, status.ID, b.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.ConfirmBlobDeleted(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	if complete, err := store.FinishAccountCleanup(ctx, *job); err != nil || complete {
		t.Fatal("generic GC bypassed multipart confirmation", err)
	}
	if err = store.Pool.QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&reservedAfter); err != nil ||
		reservedBefore != reservedAfter {
		t.Fatal("reservation released before multipart confirmation", err)
	}
	plan, err = store.PlanAccountCleanup(ctx, *job)
	if err != nil || len(plan.Blobs) != 2 {
		t.Fatal("already deleted objects omitted from multipart check", plan, err)
	}
	for _, b := range plan.Blobs {
		claim, err := store.ClaimBlobDelete(ctx, status.ID, b.ID)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err = store.ConfirmAccountBlobDeleted(ctx, *job, claim); err != nil {
				t.Fatal(err)
			}
		}
	}
	for range 2 {
		complete, err := store.FinishAccountCleanup(ctx, *job)
		if err != nil || !complete {
			t.Fatal("cleanup did not converge", err)
		}
	}
	assertUsage(t, store, status.ID, 0)
	receipt, err := store.FenceAccount(ctx, command, status)
	if err != nil || !receipt.Fenced || !receipt.Complete {
		t.Fatal("missing durable completion", receipt, err)
	}
	var metadata, filename string
	if err = store.Pool.QueryRow(ctx, `SELECT metadata::text,filename FROM app.physical_assets WHERE id=$1`, asset.ID).
		Scan(&metadata, &filename); err != nil ||
		metadata != "{}" ||
		filename != "" {
		t.Fatal("private metadata retained", err)
	}
	if err = store.PinBlobs(ctx, pin); fault.Code(err) != "state_conflict" {
		t.Fatal("released pin revived after deletion", err)
	}
}

func TestDeletionBeforeProvisioningCannotResurrectAccount(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := wire.AccountStatus{ID: uuid.NewString(), State: "DELETING", Generation: 2, Version: 2}
	command := wire.DeleteCommand{
		WorkflowID:    uuid.NewString(),
		OwnerID:       status.ID,
		Generation:    2,
		RecoveryEpoch: store.Epoch,
	}
	if _, err := store.FenceAccount(ctx, command, status); err != nil {
		t.Fatal(err)
	}
	active := status
	active.Generation = 1
	active.Version = 1
	active.State = "ACTIVE"
	old := wire.ProvisionCommand{
		WorkflowID:    uuid.NewString(),
		OwnerID:       active.ID,
		Generation:    1,
		RecoveryEpoch: store.Epoch,
	}
	if err := store.Provision(ctx, old, active); fault.Code(err) != "state_conflict" {
		t.Fatal("late provisioning accepted", err)
	}
	altered := command
	altered.WorkflowID = uuid.NewString()
	if _, err := store.FenceAccount(ctx, altered, status); fault.Code(err) != "state_conflict" {
		t.Fatal("second workflow admitted", err)
	}
	proof := wire.DeleteProof{Command: command, JournalReference: strings.Repeat("a", 64)}
	if err := store.AdmitAccountCleanup(ctx, proof); err != nil {
		t.Fatal(err)
	}
	job, err := store.Claim(ctx, []string{"ACCOUNT_CLEANUP"}, "test-account")
	if err != nil || job == nil {
		t.Fatal("cleanup missing", err)
	}
	if complete, err := store.FinishAccountCleanup(ctx, *job); err != nil || !complete {
		t.Fatal("empty account cleanup", err)
	}
}

func TestAccountCleanupCannotDeleteAnAdmittedWrite(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	active := owner(t, store)
	in := preparation(store, active, 128)
	if _, err := store.PrepareUpload(ctx, in, active); err != nil {
		t.Fatal(err)
	}
	writer, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "test-writer")
	if err != nil || writer == nil {
		t.Fatal(err)
	}
	upload, err := store.Upload(ctx, active.ID, in.Fence.UploadID)
	if err != nil {
		t.Fatal(err)
	}
	write, err := store.BeginStorageWrite(ctx, *writer, upload.Key)
	if err != nil {
		t.Fatal(err)
	}
	status := active
	status.Generation++
	status.Version++
	status.State = "DELETING"
	command := wire.DeleteCommand{
		WorkflowID:    uuid.NewString(),
		OwnerID:       status.ID,
		Generation:    status.Generation,
		RecoveryEpoch: store.Epoch,
	}
	if _, err = store.FenceAccount(ctx, command, status); err != nil {
		t.Fatal(err)
	}
	if err = store.AdmitAccountCleanup(
		ctx,
		wire.DeleteProof{Command: command, JournalReference: strings.Repeat("a", 64)},
	); err != nil {
		t.Fatal(err)
	}
	cleanup, err := store.Claim(ctx, []string{"ACCOUNT_CLEANUP"}, "test-account")
	if err != nil || cleanup == nil {
		t.Fatal(err)
	}
	if _, err = store.PlanAccountCleanup(ctx, *cleanup); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ClaimBlobDelete(ctx, status.ID, upload.BlobID); fault.Code(err) != "state_conflict" {
		t.Fatal("writer horizon bypassed", err)
	}
	if err = store.FinishStorageWrite(ctx, status.ID, write, true); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ClaimBlobDelete(ctx, status.ID, upload.BlobID); err != nil {
		t.Fatal("settled writer still blocks cleanup", err)
	}
}
