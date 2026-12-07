//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/archives"
	recoverywire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/testkit"
)

// The cross-owner rehearsal verifies checkpoint/adoption authorization. This
// test exercises resumed runtime calls through the restricted runtime role.
func TestRestoredImportBudgetRechecksCurrentQuotaWithoutRewritingAdmission(t *testing.T) {
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(ctx, cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(ctx, cfg.RuntimeDSN, "import-continuation-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := &postgres.Store{Pool: pool, Epoch: cfg.RecoveryEpoch}
	status := owner(t, s)
	archive := archiveRequest(s, status, 128)
	archive.Kind = "IMPORT"
	if _, err = s.ReserveArchive(ctx, archive, status); err != nil {
		t.Fatal(err)
	}
	q := wire.ImportBudgetRequest{
		Workflow: archive.Workflow,
		ItemKey:  uuid.NewString(),
		Files: []wire.ImportFileInput{
			{
				Key:      uuid.NewString(),
				Filename: "original.txt",
				Bytes:    128,
				MIME:     "application/octet-stream",
				SHA256:   strings.Repeat("a", 64),
			},
		},
	}
	if _, err = s.ReserveImportItem(ctx, q, status); err != nil {
		t.Fatal(err)
	}
	p := preparation(s, status, 128)
	p.Input = archiveio.FileInput(q.Files[0])
	p.Import = &wire.ImportFileRef{Workflow: q.Workflow, ItemKey: q.ItemKey, FileKey: q.Files[0].Key}
	if _, err = s.PrepareUpload(ctx, p, status); err != nil {
		t.Fatal(err)
	}
	oldRaw, _ := json.Marshal(q)
	oldHash := sha256.Sum256(oldRaw)
	stamp := recoverywire.Stamp{
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
	}
	current := q
	current.RecoveryEpoch = stamp.Epoch
	raw, _ := json.Marshal(current)
	currentHash := sha256.Sum256(raw)
	receipt := recoverywire.ImportBudgetCheckpoint{
		Stamp:             stamp,
		Workflow:          q.Workflow,
		ItemKey:           q.ItemKey,
		HistoricalSHA256:  hex.EncodeToString(oldHash[:]),
		DestinationSHA256: hex.EncodeToString(currentHash[:]),
		Present:           true,
	}
	route := recoverywire.ImportFileContinuation{
		Stamp:            stamp,
		Workflow:         q.Workflow,
		ItemKey:          q.ItemKey,
		FileKey:          q.Files[0].Key,
		Outcome:          "INTERRUPTED",
		OriginalUploadID: p.Fence.UploadID,
		OriginalAssetID:  p.Fence.AssetID,
		UploadID:         uuid.NewString(),
		AssetID:          uuid.NewString(),
		AdmissionEpoch:   stamp.Epoch,
	}
	admin, err := pgx.Connect(ctx, cfg.MigrationDSN)
	if err != nil {
		t.Fatal("connect owner operator")
	}
	defer admin.Close(ctx)
	seed := func(fn func(pgx.Tx) error) {
		t.Helper()
		tx, err := admin.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err = tx.Exec(ctx, `SET LOCAL ROLE mp_media_owner`); err != nil {
			t.Fatal(err)
		}
		if err = fn(tx); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	seed(func(tx pgx.Tx) error {
		for _, statement := range []struct {
			sql  string
			args []any
		}{
			{`UPDATE app.runtime_control SET recovery_epoch=$1 WHERE singleton`, []any{stamp.Epoch}},
			{`UPDATE app.archive_workflows SET recovery_epoch=$2 WHERE id=$1`, []any{q.ID, stamp.Epoch}},
			{`UPDATE app.upload_sessions SET reservation_settled=true,state='ABORTED' WHERE id=$1`, []any{p.Fence.UploadID}},
			{`UPDATE app.import_budget_files SET upload_id=NULL WHERE workflow_id=$1`, []any{q.ID}},
			{`UPDATE app.storage_accounts SET reserved_bytes=0,limit_bytes=1 WHERE owner_id=$1`, []any{status.ID}},
			{`INSERT INTO app.restore_import_budgets(restore_id,workflow_id,item_key,destination_epoch,record,activated) VALUES($1,$2,$3,$4,$5,true)`, []any{stamp.RestoreID, q.ID, q.ItemKey, stamp.Epoch, receipt}},
			{`INSERT INTO app.import_file_continuations(restore_id,workflow_id,item_key,file_key,destination_epoch,record,activated) VALUES($1,$2,$3,$4,$5,$6,true)`, []any{stamp.RestoreID, q.ID, q.ItemKey, q.Files[0].Key, stamp.Epoch, route}},
		} {
			if _, err := tx.Exec(ctx, statement.sql, statement.args...); err != nil {
				return err
			}
		}
		return nil
	})
	s.Epoch = stamp.Epoch
	if _, err = s.ReserveImportItem(ctx, current, status); fault.Code(err) != "quota_exceeded" {
		t.Fatal("restored retry bypassed current quota", err)
	}
	var reserved int64
	if err = pool.QueryRow(ctx, `SELECT reserved_bytes FROM app.storage_accounts WHERE owner_id=$1`, status.ID).
		Scan(&reserved); err != nil ||
		reserved != 0 {
		t.Fatal("failed retry reserved bytes", reserved, err)
	}
	seed(func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`UPDATE app.storage_accounts SET limit_bytes=1073741824 WHERE owner_id=$1`,
			status.ID,
		)
		return err
	})
	var wg sync.WaitGroup
	failures := make(chan error, 4)
	for range 4 {
		wg.Go(func() { _, err := s.ReserveImportItem(ctx, current, status); failures <- err })
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	assertUsage(t, s, status.ID, 128)
	changed := current
	changed.Files = append([]wire.ImportFileInput{}, current.Files...)
	changed.Files[0].Filename = "changed.txt"
	if _, err = s.ReserveImportItem(ctx, changed, status); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("recovery alias accepted changed file", err)
	}
	late := p
	ref := *p.Import
	ref.Workflow = current.Workflow
	late.Import = &ref
	late.Fence.RecoveryEpoch = s.Epoch
	late.Fence.UploadID = uuid.NewString()
	late.Fence.AssetID = uuid.NewString()
	if _, err = s.PrepareUpload(ctx, late, status); fault.Code(err) != "state_conflict" {
		t.Fatal("unapproved retry identifiers accepted", err)
	}
	fresh := late
	fresh.Fence.UploadID = route.UploadID
	fresh.Fence.AssetID = route.AssetID
	for range 2 {
		if _, err = s.PrepareUpload(ctx, fresh, status); err != nil {
			t.Fatal("resumed transfer", err)
		}
	}
	assertUsage(t, s, status.ID, 128)
	var valid bool
	if err = pool.QueryRow(ctx, `SELECT request_hash=$3 AND remaining_bytes=0 FROM app.import_item_budgets WHERE workflow_id=$1 AND item_key=$2`, q.ID, q.ItemKey, oldHash[:]).
		Scan(&valid); err != nil ||
		!valid {
		t.Fatal("historical admission overwritten or budget consumed twice", err)
	}
	if _, err = s.ReserveImportItem(ctx, q, status); err == nil {
		t.Fatal("old recovery epoch admitted")
	}
}
