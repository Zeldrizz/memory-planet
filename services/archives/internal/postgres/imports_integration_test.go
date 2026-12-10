//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestImportAdmissionCheckpointAndValidationFence(t *testing.T) {
	ctx := context.Background()
	s, status := fixture(t)
	in := uploads.Input{Filename: "library.zip", Bytes: 128, MIME: "application/zip", SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	sum := sha256.Sum256([]byte("source"))
	in.SHA256 = hex.EncodeToString(sum[:])
	command := workflow.Command{OwnerID: status.ID, Key: uuid.NewString(), Hash: sum[:]}
	record, err := s.BeginImport(ctx, command, in, status)
	if err != nil || record.Kind != "IMPORT" || record.State != "UPLOADING" || record.Admitted {
		t.Fatal(record, err)
	}
	duplicate, err := s.BeginImport(ctx, command, in, status)
	if err != nil || duplicate.ID != record.ID {
		t.Fatal("duplicate source workflow", duplicate, err)
	}
	if _, err = s.ImportStatus(ctx, status, record.ID); fault.Code(err) != "resource_not_found" {
		t.Fatal("unreserved workflow visible", err)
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
		ImportID: record.ID,
		Purpose:  "IMPORT",
		Bytes:    128,
		State:    "INITIALIZING",
	}
	if err = s.ImportPrepared(ctx, j, upload); err != nil {
		t.Fatal(err)
	}
	public, err := s.ImportStatus(ctx, status, record.ID)
	if err != nil || !json.Valid(public) {
		t.Fatal("admitted status missing", err)
	}
	// Before validation has run, the public contract still requires an object.
	assertValidationObject(t, public)
	listed, err := s.ImportList(ctx, status)
	if err != nil || len(listed) != 1 {
		t.Fatal("admitted import list missing", listed, err)
	}
	assertValidationObject(t, listed[0])
	j = claim(t, s, record.OwnerID, record.ID)
	upload.State = "STORED"
	upload.SHA256 = hex.EncodeToString(sum[:])
	if err = s.ImportUploaded(ctx, j, upload); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	category := uuid.NewString()
	item := format.Item{
		Key:         uuid.NewString(),
		Title:       "Original",
		Version:     1,
		State:       "DRAFT",
		Category:    category,
		Tags:        []string{},
		Collections: []string{},
		Files:       []format.File{},
	}
	if err = s.StageImportPage(ctx, j, []format.Item{item}, 1); fault.Code(err) != "state_conflict" {
		t.Fatal("checkpoint gap accepted", err)
	}
	if err = s.StageImportPage(ctx, j, []format.Item{item}, 0); err != nil {
		t.Fatal(err)
	}
	// A crash after staging must replay the same immutable page, never rewrite.
	if err = s.Retry(ctx, j, "connection_lost"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.workflows SET available_at=now() WHERE id=$1`,
		record.ID,
	); err != nil {
		t.Fatal(err)
	}
	resumed := claim(t, s, record.OwnerID, record.ID)
	if err = s.StageImportPage(ctx, j, []format.Item{item}, 0); fault.Code(err) != "state_conflict" {
		t.Fatal("stale lease staged", err)
	}
	if err = s.StageImportPage(ctx, resumed, []format.Item{item}, 0); err != nil {
		t.Fatal("safe page replay rejected", err)
	}
	changed := item
	changed.Title = "Changed"
	if err = s.StageImportPage(
		ctx,
		resumed,
		[]format.Item{changed},
		0,
	); fault.Code(
		err,
	) != "idempotency_conflict" {
		t.Fatal("snapshot rewritten", err)
	}
	report := format.Report{
		Memories: 1,
		Header: format.Header{
			Format:         "memory-planet",
			Version:        1,
			ExportedAt:     time.Now().UTC(),
			MemoryCount:    1,
			MemoriesBytes:  100,
			MemoriesSHA256: upload.SHA256,
			LibraryBytes:   100,
			LibrarySHA256:  upload.SHA256,
		},
	}
	library := format.Library{
		Categories:  []format.LibraryNode{{Key: category, Name: "Private"}},
		Tags:        []format.LibraryNode{},
		Collections: []format.LibraryNode{},
	}
	if err = s.ImportValidated(ctx, resumed, report, library, status); err != nil {
		t.Fatal(err)
	}
	ready, err := s.Workflow(ctx, record.Reference())
	if err != nil || ready.State != "READY_TO_APPLY" || ready.Phase != "IMPORT_READY" {
		t.Fatal(ready, err)
	}
	if err = s.StageImportPage(ctx, resumed, []format.Item{item}, 0); fault.Code(err) != "state_conflict" {
		t.Fatal("late validation staged", err)
	}
}

func assertValidationObject(t *testing.T, raw json.RawMessage) {
	t.Helper()
	var response map[string]json.RawMessage
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	var validation map[string]any
	if err := json.Unmarshal(response["validation"], &validation); err != nil || validation == nil {
		t.Fatalf("validation must be an object before inspection: %s (error %v)", raw, err)
	}
}
