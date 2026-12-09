//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/platform/fault"
)

func TestImportedFilePublicationUsesOrdinaryPipelineAndSurvivesImportClose(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	archive := archiveRequest(s, status, 128)
	archive.Kind = "IMPORT"
	if _, err := s.ReserveArchive(ctx, archive, status); err != nil {
		t.Fatal(err)
	}
	request := wire.ImportBudgetRequest{
		Workflow: archive.Workflow,
		ItemKey:  uuid.NewString(),
		Files: []wire.ImportFileInput{
			{
				Key:      uuid.NewString(),
				Filename: "note.txt",
				Bytes:    128,
				MIME:     "application/octet-stream",
				SHA256:   strings.Repeat("a", 64),
			},
		},
	}
	if _, err := s.ReserveImportItem(ctx, request, status); err != nil {
		t.Fatal(err)
	}
	in := preparation(s, status, 128)
	in.Input = archiveio.FileInput(request.Files[0])
	in.Import = &wire.ImportFileRef{
		Workflow: archive.Workflow,
		ItemKey:  request.ItemKey,
		FileKey:  request.Files[0].Key,
	}
	if _, err := s.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	attempt := uuid.NewString()
	write, err := s.BeginImportFileWrite(ctx, in, attempt, 128, status)
	if err != nil || !write.Allowed {
		t.Fatal(write, err)
	}
	repeat, err := s.BeginImportFileWrite(ctx, in, attempt, 128, status)
	if err != nil || repeat.Allowed || repeat.Key != write.Key {
		t.Fatal("duplicate physical write", repeat, err)
	}
	for range 2 {
		receipt, err := s.PublishImportFile(ctx, write, status)
		if err != nil || !receipt.Stored || receipt.AssetID != in.Fence.AssetID {
			t.Fatal(receipt, err)
		}
	}
	var count int
	var state string
	if err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.jobs WHERE aggregate_id=$1 AND kind='MEDIA_ATTACHMENT'`, in.Fence.AssetID).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("duplicate processing", count, err)
	}
	if err = s.Pool.QueryRow(ctx, `SELECT state FROM app.physical_assets WHERE id=$1`, in.Fence.AssetID).
		Scan(&state); err != nil ||
		state != "VERIFYING" {
		t.Fatal(state, err)
	}
	retained, err := s.RetainArchive(ctx, archive.Workflow, status)
	if err != nil || !retained.Complete || retained.Closed {
		t.Fatal(retained, err)
	}
	if _, err = s.BeginImportFileWrite(
		ctx,
		in,
		uuid.NewString(),
		128,
		status,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("write to retained source", err)
	}
	if err = s.ResumeImport(ctx, archive.Workflow, status); err != nil {
		t.Fatal(err)
	}
	replay, err := s.BeginImportFileWrite(ctx, in, uuid.NewString(), 128, status)
	if err != nil || !replay.Output.Ready || replay.Allowed {
		t.Fatal("stored file rewritten", replay, err)
	}
	closed := archive.Workflow
	closed.Generation++
	if _, err = s.CloseArchive(ctx, closed, status); err != nil {
		t.Fatal(err)
	}
	if err = s.ResumeImport(ctx, archive.Workflow, status); fault.Code(err) != "state_conflict" {
		t.Fatal("resumed closed import", err)
	}
	if err = s.Pool.QueryRow(ctx, `SELECT state FROM app.upload_sessions WHERE id=$1`, in.Fence.UploadID).
		Scan(&state); err != nil ||
		state != "STORED" {
		t.Fatal("close destroyed saved file", state, err)
	}
	if _, err = s.PublishImportFile(ctx, write, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late close publication", err)
	}
	assertUsage(t, s, status.ID, 128)
}

func TestEveryImportWriteAttemptFencesGarbageCollection(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	archive := archiveRequest(s, status, 128)
	archive.Kind = "IMPORT"
	if _, err := s.ReserveArchive(ctx, archive, status); err != nil {
		t.Fatal(err)
	}
	file := wire.ImportFileInput{
		Key:      uuid.NewString(),
		Filename: "note.txt",
		Bytes:    128,
		MIME:     "application/octet-stream",
		SHA256:   strings.Repeat("b", 64),
	}
	request := wire.ImportBudgetRequest{
		Workflow: archive.Workflow,
		ItemKey:  uuid.NewString(),
		Files:    []wire.ImportFileInput{file},
	}
	if _, err := s.ReserveImportItem(ctx, request, status); err != nil {
		t.Fatal(err)
	}
	in := preparation(s, status, 128)
	in.Input = archiveio.FileInput(file)
	in.Import = &wire.ImportFileRef{Workflow: archive.Workflow, ItemKey: request.ItemKey, FileKey: file.Key}
	if _, err := s.PrepareUpload(ctx, in, status); err != nil {
		t.Fatal(err)
	}
	first, err := s.BeginImportFileWrite(ctx, in, uuid.NewString(), 128, status)
	if err != nil {
		t.Fatal(err)
	}
	assertArchiveWriteBinding(t, s, first.Write, "app.import_file_writes", func(w archiveio.Write) error {
		altered := first
		altered.Write = w
		return s.FinishImportFileWrite(ctx, altered, true)
	})
	altered := first
	altered.Preparation.Fence.MemoryID = uuid.NewString()
	if err := s.FinishImportFileWrite(ctx, altered, true); fault.Code(err) != "state_conflict" {
		t.Fatal("import completion accepted a different preparation", err)
	}
	second, err := s.BeginImportFileWrite(ctx, in, uuid.NewString(), 128, status)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.BeginImportFileWrite(
		ctx,
		in,
		uuid.NewString(),
		128,
		status,
	); fault.Code(
		err,
	) != "dependency_unavailable" {
		t.Fatal("unbounded concurrent writers", err)
	}
	action := attachments.Action{ID: uuid.NewString(), Kind: "CANCEL_UPLOAD", Fence: in.Fence}
	if _, err = s.ApplyAction(ctx, action); err != nil {
		t.Fatal(err)
	}
	cleanup, err := s.Claim(ctx, []string{"ATTACHMENT_CLEANUP"}, "test-import-cancel")
	if err != nil || cleanup == nil {
		t.Fatal("cleanup", err)
	}
	plan, err := s.PlanCleanup(ctx, *cleanup)
	if err != nil || len(plan.BlobIDs) != 1 {
		t.Fatal(plan, err)
	}
	if err = s.FinishImportFileWrite(ctx, second, true); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0]); fault.Code(err) != "state_conflict" {
		t.Fatal("older writer ignored", err)
	}
	if err = s.FinishImportFileWrite(ctx, first, false); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0]); fault.Code(err) != "state_conflict" {
		t.Fatal("uncertain writer ignored", err)
	}
	if _, err = s.PublishImportFile(ctx, second, status); err == nil {
		t.Fatal("cancelled attachment published")
	}
	assertUsage(t, s, status.ID, 128)
	// Only this test's synthetic receipt is aged; no runtime timeout is lowered.
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.import_file_writes SET not_before=clock_timestamp()-interval '1 second' WHERE id=$1`,
		first.ID,
	); err != nil {
		t.Fatal(err)
	}
	claim, err := s.ClaimBlobDelete(ctx, status.ID, plan.BlobIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ConfirmBlobDeleted(ctx, claim); err != nil {
		t.Fatal(err)
	}
	if err = s.CompleteCleanup(ctx, *cleanup); err != nil {
		t.Fatal(err)
	}
	assertUsage(t, s, status.ID, 0)
	if _, err = s.BeginImportFileWrite(ctx, in, uuid.NewString(), 128, status); err == nil {
		t.Fatal("deleted object reopened")
	}
}
