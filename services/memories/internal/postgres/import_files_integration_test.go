//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestImportFileUsesStableSlotAndPreservesOwnerMetadata(t *testing.T) {
	ctx := context.Background()
	s := fixtureStore(t)
	directory := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, directory)
	status := directory.statuses[owner]
	workflow := exportWorkflow(s, owner)
	workflow.Kind = "IMPORT"
	memory := wire.ImportMemoryRequest{
		Workflow: workflow,
		Key:      uuid.NewString(),
		Content:  json.RawMessage(`{"title":"Imported"}`),
	}
	created, err := s.ImportMemory(ctx, memory, status)
	if err != nil {
		t.Fatal(err)
	}
	file := wire.ImportFileInput{
		Key:      uuid.NewString(),
		Filename: "original.txt",
		MIME:     "application/octet-stream",
		Bytes:    128,
		SHA256:   strings.Repeat("a", 64),
	}
	request := wire.ImportFileRequest{
		ImportFileRef: wire.ImportFileRef{Workflow: workflow, ItemKey: memory.Key, FileKey: file.Key},
		File:          file,
		DisplayName:   "Original",
		Caption:       "Caption",
	}
	first, err := s.ImportFile(ctx, request, status)
	if err != nil {
		t.Fatal(err)
	}
	if first.Fence.MemoryID != created.MemoryID || first.Import == nil || first.Fence.AssetID == file.Key {
		t.Fatal("incorrect source mapping", first)
	}
	if err = s.CompleteUploadBinding(
		ctx,
		uploads.Prepared{Fence: first.Fence, RequestHash: first.RequestHash},
	); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.attachment_slots SET display_name='User title',caption='User caption',version=version+1 WHERE id=$1`,
		first.Fence.AssetID,
	); err != nil {
		t.Fatal(err)
	}
	again, err := s.ImportFile(ctx, request, status)
	if err != nil || again.Fence != first.Fence {
		t.Fatal("duplicate slot", again, err)
	}
	var name, caption string
	if err = s.Pool.QueryRow(ctx, `SELECT display_name,caption FROM app.attachment_slots WHERE id=$1`, first.Fence.AssetID).
		Scan(&name, &caption); err != nil ||
		name != "User title" ||
		caption != "User caption" {
		t.Fatal("metadata overwritten", err)
	}
	changed := request
	changed.Caption = "Changed request"
	if _, err = s.ImportFile(ctx, changed, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("changed request accepted", err)
	}
	// A restored/new lifecycle must not admit a late slot from the old import.
	if _, err = s.Pool.Exec(
		ctx,
		`UPDATE app.memories SET lifecycle_generation=lifecycle_generation+1 WHERE id=$1`,
		created.MemoryID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ImportFile(ctx, request, status); fault.Code(err) != "state_conflict" {
		t.Fatal("old lifecycle accepted", err)
	}
}
