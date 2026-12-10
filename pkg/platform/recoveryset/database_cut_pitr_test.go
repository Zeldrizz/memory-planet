//go:build integration

package recoveryset

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
)

// The existing disposable PG/Barman case owns this socket. The production
// command uses a verified TLS-only migration connection.
func TestDatabaseCutForPITR(t *testing.T) {
	if os.Getenv("MP_TEST_POSTGRES_BACKUP") != "1" {
		t.Skip("run the isolated PostgreSQL backup fixture")
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, "host=/work/socket dbname=postgres user=postgres sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	exec := func(statement string) {
		t.Helper()
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE ROLE mp_media_owner NOLOGIN;
CREATE ROLE mp_media_runtime NOLOGIN;
GRANT CREATE ON DATABASE postgres TO mp_media_owner;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_create_restore_point(text), pg_catalog.pg_switch_wal(), pg_catalog.pg_control_system() TO mp_media_owner;
SET ROLE mp_media_owner;
CREATE SCHEMA app;`)
	exec(recovery.Schema)
	exec(shards.Schema)
	exec(`CREATE TABLE app.writer_probe(id integer PRIMARY KEY);
SELECT runtime.install_recovery_guards();`)
	scope := CutScope{Shard: Shard{Service: "media", ID: "shard-a"}, SourceEpoch: uuid.NewString(),
		SetID: uuid.NewString(), BarrierEpoch: 1}
	if err = conn.QueryRow(ctx, "SELECT database_id::text FROM runtime.recovery_barrier WHERE singleton").
		Scan(&scope.Shard.DatabaseID); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, `INSERT INTO runtime.shard_identity(singleton,service,shard_id,recovery_epoch)
VALUES(true,'media','shard-a',$1)`, scope.SourceEpoch); err != nil {
		t.Fatal(err)
	}
	if _, err = MarkDatabasePoint(ctx, conn, scope); err == nil {
		t.Fatal("an open primary created a restore point")
	}
	foreign := scope
	foreign.Shard.DatabaseID = uuid.NewString()
	if _, err = SetDatabaseCut(ctx, conn, foreign, true); err == nil {
		t.Fatal("frozen against the wrong database ID")
	}
	if _, err = SetDatabaseCut(ctx, conn, scope, true); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, "INSERT INTO app.writer_probe VALUES (1)"); err == nil {
		t.Fatal("application write committed behind the SQL barrier")
	}
	first, err := MarkDatabasePoint(ctx, conn, scope)
	if err != nil {
		t.Fatal(err)
	}
	if repeat, err := MarkDatabasePoint(ctx, conn, scope); err != nil || repeat != first {
		t.Fatal("retry generated another restore point", err)
	}
	// Model an acknowledgement lost after the WAL marker and before the
	// ledger commit. The original name stays consumed even though its LSN
	// cannot be recovered from the operator table.
	exec("UPDATE recovery_operator.points SET point=NULL")
	if _, err = MarkDatabasePoint(ctx, conn, scope); err == nil {
		t.Fatal("uncertain restore point name reused")
	}
	if _, err = SetDatabaseCut(ctx, conn, scope, false); err != nil {
		t.Fatal(err)
	}
	exec("INSERT INTO app.writer_probe VALUES (2)")
	scope.SetID, scope.BarrierEpoch = uuid.NewString(), 2
	if _, err = SetDatabaseCut(ctx, conn, scope, true); err != nil {
		t.Fatal(err)
	}
	cut, err := MarkDatabasePoint(ctx, conn, scope)
	if err != nil || !cut.valid() {
		t.Fatal(cut, err)
	}
	if err = Publish("/work/evidence/cut-point.json", cut); err != nil {
		t.Fatal(err)
	}
}
