//go:build integration

package recovery_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/migrations"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreCapabilityReceiptsAndAtomicReplay(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "identity")
	steps := []migrations.Migration{
		{Name: "000001_barrier.sql", SQL: recovery.Schema},
		{Name: "000002_restore.sql", SQL: recovery.RestoreSchema},
		{Name: "000003_history.sql", SQL: recovery.RestoreHistorySchema},
		{Name: "000004_domain.sql", SQL: `CREATE TABLE app.records(id int PRIMARY KEY,value int NOT NULL);
   INSERT INTO app.records VALUES(1,0);
   CREATE TABLE app.runtime_control(singleton boolean PRIMARY KEY,restore_required boolean NOT NULL);
   INSERT INTO app.runtime_control VALUES(true,false);
   CREATE TABLE app.privacy_replays(event_id uuid PRIMARY KEY,envelope_digest text);
   CREATE TABLE app.privacy_intents(id uuid PRIMARY KEY,owner_id uuid,action text,state text,
    envelope_hash text,journal_reference text,acknowledged_at timestamptz);`},
	}
	if err := migrations.Apply(ctx, db.MigrationDSN, "identity", steps); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "identity")
	if err := recovery.PrepareRestore(ctx, conn, target); err != nil {
		t.Fatal("prepare retry", err)
	}
	changed := target
	changed.ID = uuid.NewString()
	if err := recovery.PrepareRestore(ctx, conn, changed); err == nil {
		t.Fatal("replaced durable restore ID")
	}
	if _, err := recovery.Change(ctx, conn, target.Snapshot, false); err == nil {
		t.Fatal("backup abort opened restore")
	}
	if err := recovery.Ready(ctx, conn); err == nil {
		t.Fatal("restore is ready")
	}
	if _, err := conn.Exec(ctx, "UPDATE app.records SET value=1"); err == nil {
		t.Fatal("operator writes lack capability")
	}
	owner := uuid.NewString()
	raw, _ := json.Marshal(map[string]string{"owner_id": owner})
	event := privacysink.Verified{SchemaVersion: 2, Intent: wire.Intent{ID: uuid.NewString(), OwnerID: owner,
		Action: "ACCOUNT_DELETE", Producer: "identity", Generation: 2, Targets: raw, CreatedAt: time.Now()}}
	event.Receipt = wire.Receipt{ID: event.Intent.ID, Reference: strings.Repeat("a", 64)}
	items := []wire.Receipt{event.Receipt}
	encoded, _ := json.Marshal(items)
	manifest := wire.Manifest{Items: items, Count: len(items), Digest: wire.HexHash(encoded)}
	effect := func(ctx context.Context, tx pgx.Tx, _ privacysink.Verified, _ wire.Restriction) error {
		_, err := tx.Exec(ctx, "UPDATE app.records SET value=value+1")
		return err
	}
	if err := recovery.ReplayEvent(ctx, conn, target, event, effect); err == nil {
		t.Fatal("event before receipt validation")
	}
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err == nil {
		t.Fatal("incomplete replay accepted")
	}
	for n := 0; n < 2; n++ {
		if err := recovery.ReplayEvent(ctx, conn, target, event, effect); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := conn.QueryRow(ctx, "SELECT value FROM app.records WHERE id=1").
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("duplicate effect", count, err)
	}
	conflict := event
	conflict.Receipt.Reference = strings.Repeat("b", 64)
	if err := recovery.ReplayEvent(ctx, conn, target, conflict, effect); err == nil {
		t.Fatal("receipt conflict accepted")
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.Ready(ctx, conn); err == nil {
		t.Fatal("replay alone opened traffic")
	}
	// Even an operator granting CONNECT prematurely cannot grant the trigger bypass
	// to a runtime login that guesses the restore ID and sets a session variable.
	role := pgx.Identifier{"mp_identity_runtime"}.Sanitize()
	name := pgx.Identifier{target.TargetDatabase}.Sanitize()
	if _, err := conn.Exec(ctx, "GRANT CONNECT ON DATABASE "+name+" TO "+role); err != nil {
		t.Fatal(err)
	}
	runtime, err := pgx.Connect(ctx, db.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close(ctx)
	if _, err = runtime.Exec(
		ctx,
		`SELECT set_config('memoryplanet.restore_id',$1,false)`,
		target.ID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = runtime.Exec(ctx, "UPDATE app.records SET value=99"); err == nil {
		t.Fatal("runtime forged restore capability")
	}
	if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error { return nil }); err == nil {
		t.Fatal("operator failed to check runtime isolation")
	}
	runtime.Close(ctx)
	if _, err = conn.Exec(ctx, "REVOKE CONNECT ON DATABASE "+name+" FROM "+role); err != nil {
		t.Fatal(err)
	}
	// A missing acknowledged restriction must prevent the next replay.
	empty := wire.Manifest{Items: []wire.Receipt{}, Count: 0, Digest: wire.HexHash([]byte("[]"))}
	if err := recovery.StartReplay(ctx, conn, target, empty); err == nil {
		t.Fatal("missing acknowledged journal event accepted")
	}
	if _, err = conn.Exec(ctx, "UPDATE app.records SET value=99"); err == nil {
		t.Fatal("restore capability leaked from transaction")
	}
	// Model a new isolated database loaded from a later, frozen snapshot of an
	// already restored deployment. Its old destination is now our new source.
	if _, err = conn.Exec(ctx, `UPDATE runtime.recovery_barrier SET phase='FROZEN',
 source_database='mp_identity_original',restore_database='mp_identity_prior' WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	next := target
	next.ID = uuid.NewString()
	next.Epoch = uuid.NewString()
	next.SourceDatabase = "mp_identity_prior"
	reused := next
	reused.ID = target.ID
	if recovery.PrepareRestore(ctx, conn, reused) == nil {
		t.Fatal("old restore ID reused")
	}
	reused = next
	reused.Epoch = target.Epoch
	if recovery.PrepareRestore(ctx, conn, reused) == nil {
		t.Fatal("old runtime epoch reused")
	}
	wrongSource := next
	wrongSource.SourceDatabase = "mp_identity_unrelated"
	if recovery.PrepareRestore(ctx, conn, wrongSource) == nil {
		t.Fatal("old restore destination not bound to source")
	}
	for range 2 {
		if err = recovery.PrepareRestore(ctx, conn, next); err != nil {
			t.Fatal("subsequent disaster restore", err)
		}
	}
	var preserved bool
	if err = conn.QueryRow(ctx, `SELECT barrier_snapshot->>'restore_epoch'=$2 AND
 barrier_snapshot->>'restore_database'='mp_identity_prior' FROM runtime.restore_history WHERE restore_id=$1`, target.ID, target.Epoch).Scan(&preserved); err != nil || !preserved {
		t.Fatal("restore provenance lost", err)
	}
	if recovery.InRestoreTx(ctx, conn, target, func(pgx.Tx) error { return nil }) == nil {
		t.Fatal("previous restore capability reused")
	}
	if err = recovery.InRestoreTx(ctx, conn, next, func(pgx.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if recovery.Ready(ctx, conn) == nil {
		t.Fatal("subsequent recovery opened target")
	}

}
