//go:build integration

package recovery_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

type receiptQueryCounter struct {
	pgx.Tx
	replays int
	intents int
}

func (c *receiptQueryCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.Contains(sql, "FROM app.privacy_replays") {
		c.replays++
	}
	if strings.Contains(sql, "FROM app.privacy_intents") {
		c.intents++
	}
	return c.Tx.Query(ctx, sql, args...)
}

func TestPagedReceiptCoverageCrossesSQLBatchBoundary(t *testing.T) {
	ctx := t.Context()
	process := testkit.NewPrivacyProcess(t)
	writer, operator := process.Client(t, "memories"), process.Client(t, "operator")
	owner := uuid.NewString()
	const count = wire.MaxManifestPage + 7
	for range count {
		event := testkit.PrivacyEvent(t, owner, "memories", "MEMORY_PRIVATE", map[string]string{"memory_id": uuid.NewString()})
		if receipt, err := writer.Append(ctx, event.RawEnvelope); err != nil || receipt != event.Receipt {
			t.Fatal("native receipt append failed", err)
		}
	}
	manifest, err := operator.Manifest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer manifest.Close()
	if manifest.Summary().Count != count {
		t.Fatal(manifest.Summary())
	}
	db := testkit.OwnedDatabase(t, "identity")
	steps := []migrations.Migration{
		{Name: "000001_barrier.sql", SQL: recovery.Schema},
		{Name: "000002_restore.sql", SQL: recovery.RestoreSchema},
		{Name: "000003_history.sql", SQL: recovery.RestoreHistorySchema},
		{Name: "000004_domain.sql", SQL: `CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY,restore_required boolean NOT NULL);
   INSERT INTO app.runtime_control VALUES(true,false);
   CREATE TABLE app.privacy_replays(event_id uuid PRIMARY KEY,envelope_digest text);
   CREATE TABLE app.privacy_intents(id uuid PRIMARY KEY,owner_id uuid,action text,state text,
    envelope_hash text,journal_reference text,acknowledged_at timestamptz);`},
	}
	if err := migrations.Apply(ctx, db.MigrationDSN, "identity", steps); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "identity")
	var last wire.Receipt
	err = recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		return manifest.Walk(ctx, false, func(receipt wire.Receipt) error {
			last = receipt
			if _, err := tx.Exec(ctx, "INSERT INTO app.privacy_replays VALUES($1,$2)", receipt.ID, receipt.Reference); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO app.privacy_intents(id,owner_id,action,state,envelope_hash,journal_reference)
    VALUES($1,$2,'MEMORY_PRIVATE','DURABLE',$3,$3)`, receipt.ID, owner, receipt.Reference)
			return err
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	err = recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		counter := &receiptQueryCounter{Tx: tx}
		if err := recovery.CheckReceipts(ctx, counter, manifest); err != nil {
			return err
		}
		if counter.replays != 2 || counter.intents != 2 {
			t.Fatalf("unbounded or incomplete receipt scan: replay=%d intent=%d", counter.replays, counter.intents)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "DELETE FROM app.privacy_replays WHERE event_id=$1", last.ID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err == nil {
		t.Fatal("missing last-batch replay passed final count")
	}
	if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO app.privacy_replays VALUES($1,$2)", last.ID, last.Reference); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE app.privacy_intents SET journal_reference=$2 WHERE id=$1", last.ID, strings.Repeat("f", 64))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := recovery.StartReplay(ctx, conn, target, manifest); err == nil {
		t.Fatal("wrong acknowledged receipt in final batch accepted")
	}
	if recovery.Ready(ctx, conn) == nil {
		t.Fatal("receipt verification opened traffic")
	}
}
