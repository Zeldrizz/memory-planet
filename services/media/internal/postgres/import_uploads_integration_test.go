//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
)

func TestImportSourceUsesTemporaryCapacityAndFencesLateTransfer(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	q := archiveRequest(s, status, 128)
	q.Kind = "IMPORT"
	if _, err := s.ReserveArchive(ctx, q, status); err != nil {
		t.Fatal(err)
	}
	input := wire.ImportSourceRequest{
		Workflow: q.Workflow,
		UploadID: uuid.NewString(),
		Filename: "library.zip",
		Bytes:    128,
		MIME:     "application/zip",
		SHA256:   strings.Repeat("a", 64),
	}
	var group sync.WaitGroup
	results := make(chan error, 4)
	for range 4 {
		group.Go(func() { _, err := s.PrepareImportSource(ctx, input, status); results <- err })
	}
	group.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertUsage(t, s, status.ID, 0)
	u, err := s.ImportSourceUpload(ctx, q.Workflow, status)
	if err != nil || u.Purpose != "IMPORT" || u.ImportID != q.ID || u.AssetID != "" || u.MemoryID != "" ||
		u.Reservation != 128 {
		t.Fatal("source shape", u, err)
	}
	raw, _ := json.Marshal(u)
	for _, private := range []string{"object_key", "storage_id", "recovery_epoch", "owner_id"} {
		if strings.Contains(string(raw), private) {
			t.Fatal("private field exposed", private)
		}
	}
	init, err := s.Claim(ctx, []string{"UPLOAD_INIT"}, "fixture")
	if err != nil || init == nil || init.AggregateType != "archive_upload" {
		t.Fatal(init, err)
	}
	write, err := s.BeginStorageWrite(ctx, *init, u.Key)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.FinishStorageWrite(ctx, status.ID, write, true); err != nil {
		t.Fatal(err)
	}
	if err = s.UploadInitialized(ctx, *init, "multipart"); err != nil {
		t.Fatal(err)
	}
	if err = s.Finish(ctx, *init, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	proof := uploads.Access{Archive: &q.Workflow, Fence: attachments.Fence{UploadID: u.ID}, Mutable: true}
	part := blob.Part{Number: 1, Bytes: 128, SHA256: input.SHA256, ETag: "part"}
	if _, err = s.DeclareParts(ctx, status, proof, []blob.Part{part}); err != nil {
		t.Fatal(err)
	}
	key := uuid.NewString()
	for range 2 {
		if _, err = s.RenewUpload(ctx, status, proof, key); err != nil {
			t.Fatal(err)
		}
	}
	complete := processing.Completion{
		IdempotencyKey: uuid.NewString(),
		Parts:          []blob.Part{part},
		SHA256:         input.SHA256,
	}
	for range 2 {
		if _, err = s.CompleteUpload(ctx, status, proof, complete); err != nil {
			t.Fatal(err)
		}
	}
	job, err := s.Claim(ctx, []string{"UPLOAD_COMPLETE"}, "fixture")
	if err != nil || job == nil || job.AggregateType != "archive_upload" {
		t.Fatal(job, err)
	}
	if err = s.UploadStored(ctx, *job); err != nil {
		t.Fatal(err)
	}
	content, err := s.ImportSourceContent(ctx, q.Workflow, status)
	if err != nil || content.Bytes != 128 || content.SHA256 != input.SHA256 {
		t.Fatal(content, err)
	}
	assertUsage(t, s, status.ID, 0)
	closing := q.Workflow
	closing.Generation++
	receipt, err := s.CloseArchive(ctx, closing, status)
	if err != nil || receipt.Complete || !receipt.Closed {
		t.Fatal("released source before physical deletion", receipt, err)
	}
	if err = s.UploadStored(ctx, *job); fault.Code(err) != "state_conflict" {
		t.Fatal("late STORED accepted", err)
	}
	if _, err = s.BeginStorageWrite(ctx, *job, u.Key); fault.Code(err) != "state_conflict" {
		t.Fatal("late writer admitted", err)
	}
	if _, err = s.PrepareImportSource(ctx, input, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late source recreated", err)
	}
	if _, err = s.ImportSourceContent(ctx, q.Workflow, status); err == nil {
		t.Fatal("closed source readable")
	}
	proof.Archive = &closing
	proof.Mutable = false
	cancelled, err := s.ReadUpload(ctx, status, proof)
	if err != nil || cancelled.State != "ABORTING" {
		t.Fatal("terminal status unavailable", cancelled, err)
	}
	usage, err := s.UsageSnapshot(ctx, status)
	if err != nil || usage.Usage.TemporaryArchiveBytes != 128 {
		t.Fatal("temporary capacity released early", usage, err)
	}
}
