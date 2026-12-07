//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/fault"
)

func TestCancelledUploadRejectsLateReadyAndWaitsForJournal(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	memoryID := emptyMemory(t, store, dir, owner)
	reserved := reservation(t, store, dir, owner, memoryID)
	bind(t, store, dir, reserved)
	action := wire.Action{ID: uuid.NewString(), Fence: reserved.Fence, Kind: "CANCEL_UPLOAD"}
	for range 2 {
		actual, err := store.CloseCancelledUpload(ctx, action, keyring())
		if err != nil || actual != action {
			t.Fatal("closure repeat", err)
		}
	}
	if _, err := store.AttachmentAction(ctx, action.ID); fault.Code(err) != "resource_not_found" {
		t.Fatal("cleanup authorized before journal", err)
	}
	result, err := store.ApplyAttachment(ctx, readyResult(reserved.Fence), dir.statuses[owner])
	if err != nil || !result.Terminal || result.State != "CANCELLED" {
		t.Fatal("late READY resurrected cancelled attachment", result, err)
	}
	competing := action
	competing.ID = uuid.NewString()
	actual, err := store.CloseCancelledUpload(ctx, competing, keyring())
	if err != nil || actual != action {
		t.Fatal("equivalent compensation duplicated", err)
	}
	var count int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1`, owner).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("duplicate journal intent", count, err)
	}
}

func TestExpiredUploadKeepsFailedPlaceholderAndRejectsOldReady(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, store, dir)
	memoryID := emptyMemory(t, store, dir, owner)
	reserved := reservation(t, store, dir, owner, memoryID)
	bind(t, store, dir, reserved)
	action := wire.Action{
		ID:     uuid.NewString(),
		Fence:  reserved.Fence,
		Kind:   "CANCEL_UPLOAD",
		Reason: "EXPIRED",
	}
	if _, err := store.CloseCancelledUpload(ctx, action, keyring()); err != nil {
		t.Fatal(err)
	}
	late, err := store.ApplyAttachment(ctx, readyResult(reserved.Fence), dir.statuses[owner])
	if err != nil || !late.Terminal || late.State != "FAILED" {
		t.Fatal("expired upload resurrected", late, err)
	}
	if err = scoped(t, store, dir, owner, func(repo *postgres.Store) error {
		out, err := repo.InspectAttachment(ctx, owner, reserved.Fence.AssetID)
		if err != nil {
			return err
		}
		if out.State != "FAILED" || out.FailureCode == nil ||
			*out.FailureCode != "upload_expired_or_cancelled" {
			t.Fatal("failed placeholder disappeared", out)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
