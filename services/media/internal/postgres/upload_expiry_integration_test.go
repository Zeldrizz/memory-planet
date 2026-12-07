//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	wire "memoryplanet/contracts/attachments"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestUploadExpiryAdmitsOnceAndNeverReleasesQuotaBeforeJournal(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileUploads(ctx); err != nil {
		t.Fatal(err)
	}
	proof := uploads.Access{Fence: in.Fence, Mutable: true}
	before, err := store.ReadUpload(ctx, status, proof)
	if err != nil || before.State != "INITIALIZING" {
		t.Fatal("unexpired upload changed", before.State, err)
	}
	if _, err = store.Pool.Exec(
		ctx,
		`UPDATE app.upload_sessions SET expires_at=now()-interval '1 second' WHERE id=$1`,
		in.Fence.UploadID,
	); err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	results := make(chan error, 2)
	for range 2 {
		group.Add(1)
		go func() { defer group.Done(); results <- store.ReconcileUploads(ctx) }()
	}
	group.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	after, err := store.ReadUpload(ctx, status, proof)
	if err != nil || after.State != "EXPIRED" {
		t.Fatal("expiry missing", after.State, err)
	}
	assertUsage(t, store, status.ID, 128)
	var raw []byte
	if err = store.Pool.QueryRow(ctx, `SELECT action FROM app.upload_cancellations WHERE upload_id=$1`, in.Fence.UploadID).
		Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var action wire.Action
	if err = json.Unmarshal(raw, &action); err != nil {
		t.Fatal(err)
	}
	if action.Reason != "EXPIRED" || action.Fence != in.Fence {
		t.Fatal("wrong expiry lineage", action)
	}
	if _, err = store.BeginCancellation(
		ctx,
		status,
		proof,
		"late-user-cancel",
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("expired upload cancelled successfully", err)
	}
	var count int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE aggregate_id=$1 AND kind='UPLOAD_CANCEL'`, action.ID).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("expiry jobs duplicated", count, err)
	}
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE kind='ATTACHMENT_CLEANUP'`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("expiry prematurely authorized deletion", count, err)
	}
}
