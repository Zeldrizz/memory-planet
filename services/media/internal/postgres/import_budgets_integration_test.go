//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/platform/fault"
)

func TestImportBudgetIsAtomicAndTransfersQuotaOnlyOnce(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	status := owner(t, s)
	archive := archiveRequest(s, status, 128)
	archive.Kind = "IMPORT"
	if _, err := s.ReserveArchive(ctx, archive, status); err != nil {
		t.Fatal(err)
	}
	file := func(size int64) wire.ImportFileInput {
		return wire.ImportFileInput{
			Key:      uuid.NewString(),
			Filename: "original.bin",
			Bytes:    size,
			MIME:     "application/octet-stream",
			SHA256:   strings.Repeat("a", 64),
		}
	}
	request := wire.ImportBudgetRequest{
		Workflow: archive.Workflow,
		ItemKey:  uuid.NewString(),
		Files:    []wire.ImportFileInput{file(128), file(256)},
	}
	var wg sync.WaitGroup
	errors := make(chan error, 4)
	for range 4 {
		wg.Go(func() { _, err := s.ReserveImportItem(ctx, request, status); errors <- err })
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertUsage(t, s, status.ID, 384)
	tooBig := wire.ImportBudgetRequest{
		Workflow: archive.Workflow,
		ItemKey:  uuid.NewString(),
		Files:    []wire.ImportFileInput{file(1 << 30)},
	}
	if _, err := s.ReserveImportItem(ctx, tooBig, status); fault.Code(err) != "quota_exceeded" {
		t.Fatal("quota bypass", err)
	}
	assertUsage(t, s, status.ID, 384)
	var count int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.import_item_budgets WHERE item_key=$1`, tooBig.ItemKey).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("partial failed admission", count, err)
	}
	preparation := preparation(s, status, 128)
	preparation.Input = archiveio.FileInput(request.Files[0])
	preparation.Import = &wire.ImportFileRef{
		Workflow: archive.Workflow,
		ItemKey:  request.ItemKey,
		FileKey:  request.Files[0].Key,
	}
	for range 2 {
		if _, err := s.PrepareUpload(ctx, preparation, status); err != nil {
			t.Fatal(err)
		}
	}
	assertUsage(t, s, status.ID, 384)
	reused := preparation
	reused.Fence.AssetID = uuid.NewString()
	reused.Fence.UploadID = uuid.NewString()
	if _, err := s.PrepareUpload(ctx, reused, status); fault.Code(err) != "state_conflict" {
		t.Fatal("file budget consumed twice", err)
	}
	var state string
	if err := s.Pool.QueryRow(ctx, `SELECT state FROM app.upload_sessions WHERE id=$1`, preparation.Fence.UploadID).
		Scan(&state); err != nil ||
		state != "FINALIZING" {
		t.Fatal("wrong transfer state", state, err)
	}
	// Reducing the limit never revokes a previously admitted reservation.
	if _, err := s.Pool.Exec(
		ctx,
		`UPDATE app.storage_accounts SET limit_bytes=1 WHERE owner_id=$1`,
		status.ID,
	); err != nil {
		t.Fatal(err)
	}
	replay, err := s.ReserveImportItem(ctx, request, status)
	if err != nil || replay.Remaining != 256 {
		t.Fatal("existing reserve lost", replay, err)
	}
	closed := archive.Workflow
	closed.Generation++
	receipt, err := s.CloseArchive(ctx, closed, status)
	if err != nil || !receipt.Closed || receipt.Complete {
		t.Fatal("provisional file not tracked", receipt, err)
	}
	// Only the unconsumed 256 bytes are returned; the 128-byte physical
	// allocation still belongs to its journaled cleanup, even before a PUT.
	var reserved int64
	if err = s.Pool.QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&reserved); err != nil ||
		reserved != 128 {
		t.Fatal("premature physical refund", reserved, err)
	}
	if _, err = s.CloseArchive(ctx, closed, status); err != nil {
		t.Fatal(err)
	}
	if err = s.Pool.QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&reserved); err != nil ||
		reserved != 128 {
		t.Fatal("double refund", reserved, err)
	}
	if _, err = s.ReserveImportItem(ctx, request, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late budget admitted", err)
	}
	if _, err = s.PrepareUpload(ctx, preparation, status); fault.Code(err) != "state_conflict" {
		t.Fatal("late preparation admitted", err)
	}
	var metadata bool
	if err = s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.import_budget_files WHERE workflow_id=$1 AND input<>'{}'::jsonb)`, archive.ID).
		Scan(&metadata); err != nil ||
		metadata {
		t.Fatal("import metadata not scrubbed", err)
	}
}
