//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestImportCancellationFencesLeaseAndRetainsOnlyOutcome(t *testing.T) {
	ctx := context.Background()
	s, owner := fixture(t)
	sum := sha256.Sum256([]byte("request"))
	command := workflow.Command{OwnerID: owner.ID, Key: uuid.NewString(), Hash: sum[:]}
	record, err := s.BeginImport(
		ctx,
		command,
		uploads.Input{Filename: "source.zip", MIME: "application/zip", Bytes: 128, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		owner,
	)
	if err != nil {
		t.Fatal(err)
	}
	j := claim(t, s, record.OwnerID, record.ID)
	if err = s.ImportReserved(
		ctx,
		j,
		wire.Reservation{Workflow: j.Workflow, Bytes: 128, State: "ACTIVE"},
	); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	source, err := s.ImportPreparation(ctx, j)
	if err != nil {
		t.Fatal(err)
	}
	upload := uploads.Public{
		ID:       source.UploadID,
		ImportID: j.ID,
		Purpose:  "IMPORT",
		Bytes:    128,
		State:    "INITIALIZING",
	}
	if err = s.ImportPrepared(ctx, j, upload); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	upload.State = "STORED"
	upload.SHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if err = s.ImportUploaded(ctx, j, upload); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	item := format.Item{
		Key:      uuid.NewString(),
		Version:  1,
		State:    "DRAFT",
		Title:    "Retained title",
		Category: uuid.NewString(),
		Body:     "private source body",
	}
	if err = s.StageImportPage(ctx, j, []format.Item{item}, 0); err != nil {
		t.Fatal(err)
	}
	// The caller cannot discover another owner's import by workflow/upload ID.
	stranger := owner
	stranger.ID = uuid.NewString()
	foreign := command
	foreign.OwnerID = stranger.ID
	if _, err = s.CancelImport(ctx, foreign, stranger, record.ID); fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign cancel", err)
	}
	if _, err = s.ImportForUpload(ctx, stranger, upload.ID); fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign source", err)
	}
	if _, err = s.ImportItems(ctx, stranger, record.ID, 0); fault.Code(err) != "resource_not_found" {
		t.Fatal("foreign report", err)
	}
	var wg sync.WaitGroup
	results := make(chan workflow.Record, 4)
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() { r, e := s.CancelImport(ctx, command, owner, record.ID); results <- r; errs <- e })
	}
	wg.Wait()
	close(results)
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	for r := range results {
		if r.State != "CANCELLED" || !r.Closed || r.Generation != 2 {
			t.Fatal("duplicate close", r)
		}
	}
	if err = s.StageImportPage(ctx, j, []format.Item{item}, 0); fault.Code(err) != "state_conflict" {
		t.Fatal("late validation", err)
	}
	changed := command
	changed.Hash = make([]byte, 32)
	if _, err = s.CancelImport(ctx, changed, owner, record.ID); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("changed replay", err)
	}
	report, err := s.ImportItems(ctx, owner, record.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(report)
	var decoded struct {
		Items []struct {
			Status, Title string
			Error         string `json:"error_code"`
		}
	}
	if json.Unmarshal(raw, &decoded) != nil || len(decoded.Items) != 1 ||
		decoded.Items[0].Status != "CANCELLED" ||
		decoded.Items[0].Error != "import_cancelled" {
		t.Fatal("cancel report", string(raw))
	}
	closeJob := claim(t, s, record.OwnerID, record.ID)
	receipt := wire.CloseReceipt{Workflow: closeJob.Workflow, Closed: true, Complete: true}
	if err = s.Closed(ctx, closeJob, receipt, receipt); err != nil {
		t.Fatal(err)
	}
	var erased, retained bool
	var snapshot json.RawMessage
	if err = s.Pool.QueryRow(ctx, `SELECT i.payload_erased,w.reports_retained,i.source_snapshot FROM app.import_items i
  JOIN app.workflows w ON w.id=i.workflow_id WHERE w.id=$1`, record.ID).
		Scan(&erased, &retained, &snapshot); err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	_ = json.Unmarshal(snapshot, &fields)
	if !erased || !retained || len(fields) != 1 || fields["title"] != item.Title {
		t.Fatal("source metadata retained", string(snapshot))
	}
	// A later account deletion must scrub reports even after physical cleanup.
	deletion := identity.DeleteProof{
		Command: identity.DeleteCommand{
			WorkflowID:    uuid.NewString(),
			OwnerID:       owner.ID,
			Generation:    2,
			RecoveryEpoch: s.Epoch,
		},
		JournalReference: "test-durable-reference",
	}
	deleted := owner
	deleted.State = "DELETING"
	deleted.Generation = 2
	deleted.Version = 2
	result, err := s.DeleteAccount(ctx, deletion, deleted)
	if err != nil || result.Complete {
		t.Fatal("report not included in deletion", result, err)
	}
	closeJob = claim(t, s, record.OwnerID, record.ID)
	receipt = wire.CloseReceipt{Workflow: closeJob.Workflow, Closed: true, Complete: true}
	if err = s.Closed(ctx, closeJob, receipt, receipt); err != nil {
		t.Fatal(err)
	}
	result, err = s.DeleteAccount(ctx, deletion, deleted)
	if err != nil || !result.Complete {
		t.Fatal("deletion incomplete", result, err)
	}
	var count int
	if err = s.Pool.QueryRow(ctx, `SELECT count(*) FROM app.import_items WHERE workflow_id=$1`, record.ID).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("deleted report remains", count, err)
	}
	if _, err = s.CancelImport(ctx, command, owner, record.ID); fault.Code(err) != "state_conflict" {
		t.Fatal("stale owner resurrected", err)
	}
}
