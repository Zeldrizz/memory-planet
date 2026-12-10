//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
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

func TestCompletionCannotReplaceInitialDigestOrConsumeRetryKey(t *testing.T) {
	ctx := t.Context()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	sum := sha256.Sum256(make([]byte, 128))
	in.Input.SHA256 = hex.EncodeToString(sum[:])
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	job, err := store.Claim(ctx, []string{"UPLOAD_INIT"}, "fixture")
	if err != nil || job == nil {
		t.Fatal("initialization job", err)
	}
	if err := store.UploadInitialized(ctx, *job, "multipart"); err != nil {
		t.Fatal(err)
	}
	proof := wire.Access{Fence: in.Fence, Mutable: true}
	part := blob.Part{Number: 1, Bytes: 128, SHA256: in.Input.SHA256, ETag: "fixture-part-receipt"}
	if _, err := store.DeclareParts(ctx, status, proof, []blob.Part{part}); err != nil {
		t.Fatal(err)
	}
	command := processing.Completion{IdempotencyKey: uuid.NewString(), Parts: []blob.Part{part}, SHA256: strings.Repeat("a", 64)}
	if _, err := store.CompleteUpload(ctx, status, proof, command); fault.Code(err) != "state_conflict" {
		t.Fatal("changed initial digest accepted", err)
	}
	var state, digest string
	var jobs, receipts int
	if err := store.Pool.QueryRow(ctx, `SELECT state,expected_sha256,
 (SELECT count(*) FROM app.jobs WHERE kind='UPLOAD_COMPLETE' AND aggregate_id=$1),
 (SELECT count(*) FROM app.upload_commands WHERE upload_id=$1 AND action='complete')
 FROM app.upload_sessions WHERE id=$1`, in.Fence.UploadID).Scan(&state, &digest, &jobs, &receipts); err != nil {
		t.Fatal(err)
	}
	if state != "UPLOADING" || digest != in.Input.SHA256 || jobs != 0 || receipts != 0 {
		t.Fatal("rejected completion altered durable state", state, digest, jobs, receipts)
	}
	command.SHA256 = in.Input.SHA256
	for range 2 {
		out, err := store.CompleteUpload(ctx, status, proof, command)
		if err != nil || out.State != "FINALIZING" || out.SHA256 != in.Input.SHA256 {
			t.Fatal("correct retry", out, err)
		}
	}
	if err := store.Pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM app.jobs WHERE kind='UPLOAD_COMPLETE' AND aggregate_id=$1),
 (SELECT count(*) FROM app.upload_commands WHERE upload_id=$1 AND action='complete')`, in.Fence.UploadID).Scan(&jobs, &receipts); err != nil || jobs != 1 || receipts != 1 {
		t.Fatal("completion was duplicated", jobs, receipts, err)
	}
	assertUsage(t, store, status.ID, 128)
}
