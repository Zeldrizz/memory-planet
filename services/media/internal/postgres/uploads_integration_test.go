//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"

	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/upload"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

func fixtureStore(t *testing.T) *postgres.Store {
	t.Helper()
	cfg := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(context.Background(), cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(context.Background(), cfg.RuntimeDSN, "media-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &postgres.Store{Pool: pool, Epoch: cfg.RecoveryEpoch}
}
func owner(t *testing.T, s *postgres.Store) identity.AccountStatus {
	t.Helper()
	status := identity.AccountStatus{
		ID:          uuid.NewString(),
		State:       "ACTIVE",
		Generation:  1,
		Version:     1,
		Provisioned: true,
	}
	command := identity.ProvisionCommand{
		OwnerID:       status.ID,
		Generation:    1,
		WorkflowID:    uuid.NewString(),
		RecoveryEpoch: s.Epoch,
	}
	for range 2 {
		if err := s.Provision(context.Background(), command, status); err != nil {
			t.Fatal(err)
		}
	}
	return status
}
func preparation(s *postgres.Store, status identity.AccountStatus, size int64) wire.Preparation {
	hash := sha256.Sum256([]byte(uuid.NewString()))
	return wire.Preparation{
		Fence: attachments.Fence{
			OwnerID:          status.ID,
			UploadID:         uuid.NewString(),
			AssetID:          uuid.NewString(),
			MemoryID:         uuid.NewString(),
			OwnerGeneration:  status.Generation,
			MemoryGeneration: 1,
			AssetGeneration:  1,
			RecoveryEpoch:    s.Epoch,
		},
		Input: wire.Input{
			Filename: "document.bin",
			MIME:     "application/octet-stream",
			Bytes:    size,
		},
		Kind:        "ATTACHMENT",
		RequestHash: hash[:],
	}
}
func assertUsage(t *testing.T, s *postgres.Store, owner string, expected int64) {
	t.Helper()
	var reserved, committed, limit int64
	if err := s.Pool.QueryRow(context.Background(), `SELECT reserved_bytes,committed_bytes,limit_bytes FROM app.storage_accounts
        WHERE owner_id=$1`, owner).
		Scan(&reserved, &committed, &limit); err != nil {
		t.Fatal(err)
	}
	if reserved != expected || committed != 0 || limit != 1<<30 {
		t.Fatalf("incorrect quota reserved=%d committed=%d limit=%d", reserved, committed, limit)
	}
}
func TestPreparationUsesOwnedQuotaAndStableIDs(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	for range 2 {
		out, err := store.PrepareUpload(ctx, in, status)
		if err != nil || !upload.SameReceipt(in, out) {
			t.Fatal("preparation retry", err)
		}
	}
	assertUsage(t, store, status.ID, 128)
	altered := in
	altered.Input.Bytes++
	if _, err := store.PrepareUpload(ctx, altered, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("conflicting retry accepted", err)
	}
	public, err := store.PreparedUpload(ctx, in.Fence.UploadID, status.ID, status)
	if err != nil || public.ID != in.Fence.UploadID || public.State != "INITIALIZING" ||
		public.PartCount != 1 ||
		public.Parts == nil {
		t.Fatal("public upload differs from legacy shape", public, err)
	}
	data, _ := json.Marshal(public)
	var fields map[string]any
	_ = json.Unmarshal(data, &fields)
	for _, key := range []string{"object_key", "blob_id", "owner_id", "recovery_epoch", "storage_id"} {
		if _, ok := fields[key]; ok {
			t.Fatal("private physical identifier leaked", key)
		}
	}
	other := owner(t, store)
	if _, err = store.PreparedUpload(
		ctx,
		in.Fence.UploadID,
		other.ID,
		other,
	); fault.Code(
		err,
	) != "resource_not_found" {
		t.Fatal("another account read upload", err)
	}
	if _, err = store.Pool.Exec(
		ctx,
		`UPDATE app.storage_accounts SET tombstoned=true,generation=2 WHERE owner_id=$1`,
		status.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = store.PrepareUpload(ctx, in, status); fault.Code(err) != "state_conflict" {
		t.Fatal("stale identity resurrected owner", err)
	}
}
func TestConcurrentPreparationCannotOverspend(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	const size = int64(600 << 20)
	start := make(chan struct{})
	outcomes := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		in := preparation(store, status, size)
		wg.Go(func() { <-start; _, err := store.PrepareUpload(ctx, in, status); outcomes <- err })
	}
	close(start)
	wg.Wait()
	close(outcomes)
	accepted, denied := 0, 0
	for err := range outcomes {
		switch fault.Code(err) {
		case "quota_exceeded":
			denied++
		default:
			if err != nil {
				t.Fatal(err)
			}
			accepted++
		}
	}
	if accepted != 1 || denied != 1 {
		t.Fatal("quota race", accepted, denied)
	}
	assertUsage(t, store, status.ID, size)
}
func TestCompensationBeforePreparationLeavesPermanentFence(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	action := attachments.Action{ID: uuid.NewString(), Fence: in.Fence, Kind: "CANCEL_UPLOAD"}
	for range 2 {
		out, err := store.ApplyAction(ctx, action)
		if err != nil || out.State != "COMPLETE" {
			t.Fatal("negative preparation receipt", out, err)
		}
	}
	if _, err := store.PrepareUpload(ctx, in, status); fault.Code(err) != "state_conflict" {
		t.Fatal("cancelled upload prepared late", err)
	}
	assertUsage(t, store, status.ID, 0)
}
func TestCompensationCancelsOnlyOriginalGeneration(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	status := owner(t, store)
	in := preparation(store, status, 128)
	if _, err := store.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	action := attachments.Action{ID: uuid.NewString(), Fence: in.Fence, Kind: "CANCEL_UPLOAD"}
	out, err := store.ApplyAction(ctx, action)
	if err != nil || out.State != "ACCEPTED" {
		t.Fatal(out, err)
	}
	// Releasing quota before S3 cleanup is confirmed would permit unaccounted
	// objects. A restrictive action cancels writes, then cleanup settles bytes.
	assertUsage(t, store, status.ID, 128)
	if _, err = store.PrepareUpload(ctx, in, status); fault.Code(err) != "state_conflict" {
		t.Fatal("cancelled retry revived multipart", err)
	}
	changed := action
	changed.ID = uuid.NewString()
	out, err = store.ApplyAction(ctx, changed)
	if err != nil || out.State != "OBSOLETE" {
		t.Fatal("old generation modified newer state", out, err)
	}
	var count int
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE kind='ATTACHMENT_CLEANUP'`).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("cleanup duplicated", count, err)
	}
}
