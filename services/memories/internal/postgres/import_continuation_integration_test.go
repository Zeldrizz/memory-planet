//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	recoverywire "memoryplanet/contracts/recovery"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/testkit"
)

func TestRestoredImportCreatesFreshSlotWithoutChangingOldMetadata(t *testing.T) {
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "memories")
	if err := migrations.Apply(ctx, cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(ctx, cfg.RuntimeDSN, "import-route-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := &postgres.Store{Pool: pool, Epoch: cfg.RecoveryEpoch}
	directory := directory{statuses: map[string]identity.AccountStatus{}}
	owner := seed(t, s, directory)
	status := directory.statuses[owner]
	w := exportWorkflow(s, owner)
	w.Kind = "IMPORT"
	memory := wire.ImportMemoryRequest{
		Workflow: w,
		Key:      uuid.NewString(),
		Content:  json.RawMessage(`{"title":"Original memory"}`),
	}
	created, err := s.ImportMemory(ctx, memory, status)
	if err != nil {
		t.Fatal(err)
	}
	file := wire.ImportFileInput{
		Key:      uuid.NewString(),
		Filename: "original.txt",
		Bytes:    128,
		MIME:     "application/octet-stream",
		SHA256:   strings.Repeat("a", 64),
	}
	original := wire.ImportFileRequest{
		ImportFileRef: wire.ImportFileRef{Workflow: w, ItemKey: memory.Key, FileKey: file.Key},
		File:          file,
		Caption:       "Original caption",
	}
	first, err := s.ImportFile(ctx, original, status)
	if err != nil {
		t.Fatal(err)
	}
	stamp := recoverywire.Stamp{
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
	}
	current := original
	current.RecoveryEpoch = stamp.Epoch
	raw, _ := json.Marshal(current)
	hash := sha256.Sum256(raw)
	c := recoverywire.ImportFileContinuation{
		Stamp:            stamp,
		Workflow:         w,
		ItemKey:          memory.Key,
		FileKey:          file.Key,
		Outcome:          "INTERRUPTED",
		OriginalUploadID: first.Fence.UploadID,
		OriginalAssetID:  first.Fence.AssetID,
		UploadID:         uuid.NewString(),
		AssetID:          uuid.NewString(),
		AdmissionEpoch:   stamp.Epoch,
		RequestSHA256:    hex.EncodeToString(hash[:]),
	}
	admin, err := pgx.Connect(ctx, cfg.MigrationDSN)
	if err != nil {
		t.Fatal("connect owner operator")
	}
	defer admin.Close(ctx)
	tx, err := admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `SET LOCAL ROLE mp_memories_owner`); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`UPDATE app.runtime_control SET recovery_epoch=$1 WHERE singleton`, []any{stamp.Epoch}},
		{`UPDATE app.import_workflows SET recovery_epoch=$2 WHERE id=$1`, []any{w.ID, stamp.Epoch}},
		{`UPDATE app.upload_sagas SET state='CANCELLED' WHERE id=$1`, []any{first.Fence.UploadID}},
		{`UPDATE app.attachment_slots SET state='CANCELLED',display_name='User title',caption='User caption',terminal=true WHERE id=$1`, []any{first.Fence.AssetID}},
		{`UPDATE app.memories SET title='User memory' WHERE id=$1`, []any{created.MemoryID}},
		{`INSERT INTO app.import_file_continuations(restore_id,workflow_id,item_key,file_key,destination_epoch,record,activated) VALUES($1,$2,$3,$4,$5,$6,true)`, []any{stamp.RestoreID, w.ID, memory.Key, file.Key, stamp.Epoch, c}},
	} {
		if _, err = tx.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	s.Epoch = stamp.Epoch
	fresh, err := s.ImportFile(ctx, current, status)
	if err != nil || fresh.Fence.UploadID != c.UploadID || fresh.Fence.AssetID != c.AssetID ||
		fresh.Fence.MemoryID != created.MemoryID {
		t.Fatal("wrong restored slot", err)
	}
	again, err := s.ImportFile(ctx, current, status)
	if err != nil || again.Fence != fresh.Fence {
		t.Fatal("duplicate restored slot", err)
	}
	var valid bool
	if err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.attachment_slots WHERE id=$1 AND terminal AND caption='User caption' AND display_name='User title')
 AND EXISTS(SELECT 1 FROM app.memories WHERE id=$2 AND title='User memory')
 AND EXISTS(SELECT 1 FROM app.upload_sagas WHERE id=$3 AND preparation=$4::jsonb)`, first.Fence.AssetID, created.MemoryID, first.Fence.UploadID, first).
		Scan(&valid); err != nil ||
		!valid {
		t.Fatal("continuation changed historical metadata", err)
	}
	changed := current
	changed.Caption = "Changed source"
	if _, err = s.ImportFile(ctx, changed, status); err == nil {
		t.Fatal("continuation ignored source mismatch")
	}
	if _, err = s.ImportFile(ctx, original, status); err == nil {
		t.Fatal("old workflow epoch admitted")
	}
}
