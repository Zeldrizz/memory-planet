//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"memoryplanet/platform/fault"
)

func TestPrivateInspectionRequiresOwnerAndPhysicalLifecycle(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, job := processingJob(t, store, status, "IMAGE")
	if err := store.MediaVerified(
		ctx,
		job,
		"image/png",
		map[string]any{"location": map[string]float64{"lon": 1, "lat": 2}},
	); err != nil {
		t.Fatal(err)
	}
	result, err := store.InspectAsset(ctx, status, in.Fence)
	if err != nil || !result.OriginalAvailable || result.Attempt != 1 {
		t.Fatal(result, err)
	}
	other := owner(t, store)
	if _, err = store.InspectAsset(ctx, other, in.Fence); fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign metadata readable", err)
	}
	blocked := status
	blocked.Blocked = true
	if _, err = store.InspectAsset(ctx, blocked, in.Fence); fault.Code(err) != "resource_not_found" {
		t.Fatal("blocked session readable", err)
	}
	deleted := status
	deleted.State = "DELETING"
	deleted.Generation++
	if _, err = store.InspectAsset(ctx, deleted, in.Fence); fault.Code(err) != "resource_not_found" {
		t.Fatal("deletion generation readable", err)
	}
	if _, err = store.Pool.Exec(
		ctx,
		`UPDATE app.storage_accounts SET tombstoned=true WHERE owner_id=$1`,
		status.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = store.InspectAsset(ctx, status, in.Fence); fault.Code(err) != "state_conflict" {
		t.Fatal("old live status bypassed tombstone", err)
	}
}
