//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/archives/internal/format"
	"memoryplanet/archives/internal/importer"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

type importPreparationRepository interface {
	workflow.Repository
	importer.Repository
}

func validatedImport(
	t *testing.T,
	s importPreparationRepository,
	owner identity.AccountStatus,
	items []format.Item,
) string {
	t.Helper()
	ctx := context.Background()
	sum := sha256.Sum256([]byte(uuid.NewString()))
	record, err := s.BeginImport(
		ctx,
		workflow.Command{OwnerID: owner.ID, Key: uuid.NewString(), Hash: sum[:]},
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
	upload.SHA256 = strings.Repeat("a", 64)
	if err = s.ImportUploaded(ctx, j, upload); err != nil {
		t.Fatal(err)
	}
	j = claim(t, s, record.OwnerID, record.ID)
	if err = s.StageImportPage(ctx, j, items, 0); err != nil {
		t.Fatal(err)
	}
	report := format.Report{
		Header: format.Header{
			Format:         "memory-planet",
			Version:        1,
			ExportedAt:     time.Now(),
			LibraryBytes:   2,
			MemoriesSHA256: upload.SHA256,
			LibrarySHA256:  upload.SHA256,
		},
		Memories: len(items),
	}
	if err = s.ImportValidated(ctx, j, report, format.Library{}, owner); err != nil {
		t.Fatal(err)
	}
	return record.ID
}

func TestImportApplyPartialRetryAndTerminalFences(t *testing.T) {
	s, owner := fixture(t)
	ctx := context.Background()
	items := []format.Item{
		{Key: uuid.NewString(), Title: "first", Files: []format.File{}},
		{Key: uuid.NewString(), Title: "second"},
	}
	id := validatedImport(t, s, owner, items)
	sum := sha256.Sum256([]byte("apply:" + id))
	command := workflow.Command{OwnerID: owner.ID, Key: uuid.NewString(), Hash: sum[:]}
	for range 2 {
		if err := s.ApplyImport(ctx, command, owner, id); err != nil {
			t.Fatal(err)
		}
	}
	j := claim(t, s, owner.ID, id)
	page, err := s.ImportApplyPage(ctx, j, 0)
	if err != nil || len(page) != 1 || page[0].Key != items[0].Key {
		t.Fatal("bounded page", page, err)
	}
	memory := wire.ImportMemoryReceipt{
		Workflow:         j.Workflow,
		Key:              items[0].Key,
		MemoryID:         uuid.NewString(),
		MemoryGeneration: 1,
	}
	if err = s.ImportMemoryMapped(ctx, j, items[0].Key, memory); err != nil {
		t.Fatal(err)
	}
	if err = s.ImportItemFinished(ctx, j, items[0].Key, "", 1); err != nil {
		t.Fatal(err)
	}
	if err = s.ImportItemFinished(ctx, j, items[1].Key, "quota_exceeded", 2); err != nil {
		t.Fatal(err)
	}
	if err = s.ImportApplyFinished(ctx, j); err != nil {
		t.Fatal(err)
	}
	record, err := s.Workflow(ctx, workflow.Reference{OwnerID: owner.ID, ID: id})
	if err != nil || record.State != "PARTIAL" || record.Generation != 1 {
		t.Fatal(record, err)
	}
	retained := claim(t, s, owner.ID, id)
	if err = s.ImportRetained(
		ctx,
		retained,
		wire.CloseReceipt{Workflow: retained.Workflow, Complete: true},
	); err != nil {
		t.Fatal(err)
	}
	// Replaying the same user command observes its outcome, not a new round.
	if err = s.ApplyImport(ctx, command, owner, id); err != nil {
		t.Fatal(err)
	}
	if next, err := s.Claim(ctx, workflow.Reference{OwnerID: owner.ID, ID: id}); err != nil || next != nil {
		t.Fatal("duplicate command restarted partial import", next, err)
	}
	command.Key = uuid.NewString()
	if err = s.ApplyImport(ctx, command, owner, id); err != nil {
		t.Fatal(err)
	}
	retry := claim(t, s, owner.ID, id)
	if retry.Workflow != j.Workflow {
		t.Fatal("retry changed destination fences")
	}
	if err = s.ImportItemFinished(ctx, j, items[0].Key, "", 1); fault.Code(err) != "state_conflict" {
		t.Fatal("stale worker", err)
	}
	done, err := s.ImportItemApplied(ctx, retry, items[0].Key)
	if err != nil || !done {
		t.Fatal("lost completed item", done, err)
	}
	if err = s.ImportItemFinished(ctx, retry, items[0].Key, "", 1); err != nil {
		t.Fatal(err)
	}
	memory.Key = items[1].Key
	memory.MemoryID = uuid.NewString()
	if err = s.ImportMemoryMapped(ctx, retry, items[1].Key, memory); err != nil {
		t.Fatal(err)
	}
	// Missing files and null files both mean zero for a text-only memory.
	if err = s.ImportItemFinished(ctx, retry, items[1].Key, "", 2); err != nil {
		t.Fatal(err)
	}
	if err = s.ImportApplyFinished(ctx, retry); err != nil {
		t.Fatal(err)
	}
	raw, err := s.ImportStatus(ctx, owner, id)
	if err != nil {
		t.Fatal(err)
	}
	var status struct {
		State  string
		Counts map[string]int
	}
	if json.Unmarshal(raw, &status) != nil || status.State != "COMPLETED" || status.Counts["applied"] != 2 ||
		status.Counts["failed"] != 0 {
		t.Fatal(string(raw))
	}
	if _, err = s.CancelImport(ctx, command, owner, id); err != nil {
		t.Fatal(err)
	}
	if err = s.ImportMemoryMapped(ctx, retry, items[1].Key, memory); fault.Code(err) != "state_conflict" {
		t.Fatal("late mapping", err)
	}
	command.Key = uuid.NewString()
	if err = s.ApplyImport(ctx, command, owner, id); fault.Code(err) != "state_conflict" {
		t.Fatal("reopened closed import", err)
	}
}

func TestImportFileDeliverySurvivesPartialRetryButRequiresCurrentLease(t *testing.T) {
	s, owner := fixture(t)
	ctx := context.Background()
	item := format.Item{
		Key:   uuid.NewString(),
		Title: "Partially imported",
		Files: []format.File{{Key: uuid.NewString()}, {Key: uuid.NewString()}},
	}
	id := validatedImport(t, s, owner, []format.Item{item})
	hash := sha256.Sum256([]byte("apply:" + id))
	command := workflow.Command{OwnerID: owner.ID, Key: uuid.NewString(), Hash: hash[:]}
	if err := s.ApplyImport(ctx, command, owner, id); err != nil {
		t.Fatal(err)
	}
	first := claim(t, s, owner.ID, id)
	memory := wire.ImportMemoryReceipt{
		Workflow:         first.Workflow,
		Key:              item.Key,
		MemoryID:         uuid.NewString(),
		MemoryGeneration: 1,
	}
	if err := s.ImportMemoryMapped(ctx, first, item.Key, memory); err != nil {
		t.Fatal(err)
	}
	for n, file := range item.Files {
		ref := wire.ImportFileRef{Workflow: first.Workflow, ItemKey: item.Key, FileKey: file.Key}
		preparation := uploads.Preparation{
			Import: &ref,
			Fence: attachments.Fence{
				OwnerID:          owner.ID,
				MemoryID:         memory.MemoryID,
				AssetID:          uuid.NewString(),
				UploadID:         uuid.NewString(),
				AssetGeneration:  1,
				MemoryGeneration: 1,
				OwnerGeneration:  1,
				RecoveryEpoch:    first.RecoveryEpoch,
			},
		}
		if err := s.ImportFileMapped(ctx, first, item.Key, file.Key, preparation); err != nil {
			t.Fatal(err)
		}
		if delivered, err := s.ImportFileDelivered(ctx, first, item.Key, file.Key); err != nil || delivered {
			t.Fatal("mapping mistaken for delivery", err)
		}
		if n == 0 {
			for range 2 {
				if err := s.ImportFileStored(
					ctx,
					first,
					item.Key,
					file.Key,
					preparation.Fence.UploadID,
					preparation.Fence.AssetID,
				); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := s.ImportItemFinished(ctx, first, item.Key, "quota_exceeded", 1); err != nil {
		t.Fatal(err)
	}
	if err := s.ImportApplyFinished(ctx, first); err != nil {
		t.Fatal(err)
	}
	retained := claim(t, s, owner.ID, id)
	if err := s.ImportRetained(
		ctx,
		retained,
		wire.CloseReceipt{Workflow: retained.Workflow, Complete: true},
	); err != nil {
		t.Fatal(err)
	}
	command.Key = uuid.NewString()
	if err := s.ApplyImport(ctx, command, owner, id); err != nil {
		t.Fatal(err)
	}
	retry := claim(t, s, owner.ID, id)
	if _, err := s.ImportFileDelivered(
		ctx,
		first,
		item.Key,
		item.Files[0].Key,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("stale worker read a delivery checkpoint", err)
	}
	for n, file := range item.Files {
		delivered, err := s.ImportFileDelivered(ctx, retry, item.Key, file.Key)
		if err != nil || delivered != (n == 0) {
			t.Fatal("partial retry lost delivery outcome", n, err)
		}
	}
	if _, err := s.CancelImport(ctx, command, owner, id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ImportFileDelivered(
		ctx,
		retry,
		item.Key,
		item.Files[0].Key,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("cancelled import kept an active worker", err)
	}
}
