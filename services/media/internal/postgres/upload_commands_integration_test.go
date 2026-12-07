//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func TestRenewalRetryDoesNotConsumeLimitOrChangeReservation(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	job, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "fixture")
	if err != nil || job == nil {
		t.Fatal(err)
	}
	if err = store.UploadInitialized(ctx, *job, "multipart"); err != nil {
		t.Fatal(err)
	}
	proof := wire.Access{Fence: in.Fence, Mutable: true}
	// A failed command must not reserve its idempotency key.
	if _, err = store.Pool.Exec(
		ctx,
		`UPDATE app.upload_sessions SET expires_at=now()-interval '1 second' WHERE id=$1`,
		in.Fence.UploadID,
	); err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	if _, err = store.RenewUpload(ctx, status, proof, key); fault.Code(err) != "operation_expired" {
		t.Fatal(err)
	}
	if _, err = store.Pool.Exec(
		ctx,
		`UPDATE app.upload_sessions SET expires_at=now()+interval '1 hour' WHERE id=$1`,
		in.Fence.UploadID,
	); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	var group sync.WaitGroup
	for range 2 {
		group.Add(1)
		go func() { defer group.Done(); _, e := store.RenewUpload(ctx, status, proof, key); results <- e }()
	}
	group.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err = store.Pool.QueryRow(ctx, `SELECT renew_count FROM app.upload_sessions WHERE id=$1`, in.Fence.UploadID).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("renewed twice", count, err)
	}
	for range 2 {
		if _, err = store.RenewUpload(ctx, status, proof, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = store.RenewUpload(
		ctx,
		status,
		proof,
		uuid.NewString(),
	); fault.Code(
		err,
	) != "operation_expired" {
		t.Fatal("renewal limit bypass", err)
	}
	before, err := store.ReadUpload(ctx, status, proof)
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := store.RenewUpload(ctx, status, proof, key)
	if err != nil || !before.ExpiresAt.Equal(repeated.ExpiresAt) ||
		time.Until(repeated.ExpiresAt) < 23*time.Hour {
		t.Fatal("retry extended expiration", err)
	}
	assertUsage(t, store, status.ID, 128)
}

func TestCompletionKeyRejectsPayloadChangeAfterStored(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in, _ := processingJob(t, store, status, "ATTACHMENT")
	proof := wire.Access{Fence: in.Fence, Mutable: true}
	current, err := store.ReadUpload(ctx, status, proof)
	if err != nil {
		t.Fatal(err)
	}
	command := processing.Completion{
		IdempotencyKey: uuid.NewString(),
		Parts:          current.Parts,
		SHA256:         current.SHA256,
	}
	for range 2 {
		if _, err = store.CompleteUpload(ctx, status, proof, command); err != nil {
			t.Fatal("completion replay", err)
		}
	}
	command.Parts[0].ETag = "another object"
	if _, err = store.CompleteUpload(ctx, status, proof, command); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("changed completion accepted", err)
	}
}
