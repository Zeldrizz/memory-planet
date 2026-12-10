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
	config := localBackupConnection(t)
	admin, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"CREATE ROLE mp_media_owner NOLOGIN",
		"CREATE ROLE mp_media_runtime LOGIN",
		"CREATE ROLE mp_media_migration LOGIN IN ROLE mp_media_owner",
		"CREATE DATABASE mp_media OWNER mp_media_owner",
		"GRANT CONNECT ON DATABASE mp_media TO mp_media_runtime,mp_media_migration",
	} {
		if _, err := admin.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	if err := admin.Close(ctx); err != nil {
		t.Fatal(err)
	}
	config.Database = "mp_media"
	conn, err := pgx.ConnectConfig(ctx, config)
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
	exec("GRANT EXECUTE ON FUNCTION pg_catalog.pg_create_restore_point(text), pg_catalog.pg_switch_wal(), pg_catalog.pg_control_system() TO mp_media_owner")
	exec("SET ROLE mp_media_owner; CREATE SCHEMA app")
	exec(recovery.Schema)
	exec(recovery.RestoreSchema)
	exec(recovery.RestoreHistorySchema)
	exec(shards.Schema)
	exec(`CREATE TABLE app.writer_probe(id integer PRIMARY KEY);
SELECT runtime.install_recovery_guards();`)
	scope := CutScope{Shard: Shard{Service: "media", ID: "media-00"}, SourceEpoch: uuid.NewString(),
		SetID: uuid.NewString(), BarrierEpoch: 1}
	if err = conn.QueryRow(ctx, "SELECT database_id::text FROM runtime.recovery_barrier WHERE singleton").
		Scan(&scope.Shard.DatabaseID); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, `INSERT INTO runtime.shard_identity(singleton,service,shard_id,recovery_epoch)
VALUES(true,'media','media-00',$1)`, scope.SourceEpoch); err != nil {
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

func localBackupConnection(t *testing.T) *pgx.ConnConfig {
	t.Helper()
	config, err := pgx.ParseConfig("host=/work/socket dbname=postgres user=postgres sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func TestPrepareRestoredPrimaryAfterPITR(t *testing.T) {
	if os.Getenv("MP_TEST_POSTGRES_BACKUP") != "1" {
		t.Skip("run the isolated PostgreSQL backup fixture")
	}
	ctx := t.Context()
	var cut DatabasePoint
	if err := DecodePrivate("/work/evidence/cut-point.json", &cut); err != nil {
		t.Fatal(err)
	}
	// The production CLI authenticates the signed set before extracting these
	// same values. The test received the actual point from the backup case.
	const restoreID = "9ab1e2d6-f945-4797-a2d5-8561f87cc54e"
	const targetEpoch = "8e103de2-bdeb-42c8-aeaa-11e4f45eb7a2"
	target := PrimaryTarget{
		target: recovery.RestoreTarget{
			ID: restoreID, Epoch: targetEpoch, Owner: "media",
			SourceDatabase: "mp_media", TargetDatabase: "mp_media_r_9ab1e2d6f9454797a2d58561f87cc54e",
			DatabaseID: cut.Scope.Shard.DatabaseID, Snapshot: cut.Scope.fence(),
		},
		shard: cut.Scope.Shard, sourceEpoch: cut.Scope.SourceEpoch,
		systemID: cut.SystemID, replayLSN: cut.LSN, proof: "fixture-proof/" + restoreID,
	}
	config := localBackupConnection(t)
	if os.Getenv("MP_TEST_RESTORE_RESTARTED") != "1" {
		wrong := target
		wrong.replayLSN = "0/1"
		if err := wrong.prepare(ctx, config); err == nil {
			t.Fatal("a different WAL position allowed a rename")
		}
		wrong = target
		wrong.shard.ID = "media-01"
		if err := wrong.prepare(ctx, config); err == nil {
			t.Fatal("a different physical primary allowed a rename")
		}
		// Hold a connection so PostgreSQL refuses the rename. Its transaction
		// must leave the old name and ACL unchanged.
		existing := config.Copy()
		existing.Database = target.target.SourceDatabase
		conn, err := pgx.ConnectConfig(ctx, existing)
		if err != nil {
			t.Fatal(err)
		}
		if err := target.prepare(ctx, config); err == nil {
			t.Fatal("renaming a busy database unexpectedly succeeded")
		}
		var unchanged bool
		if err := conn.QueryRow(ctx, "SELECT has_database_privilege('mp_media_runtime',current_database(),'CONNECT')").
			Scan(&unchanged); err != nil || !unchanged {
			t.Fatal("failed rename changed runtime grants", err)
		}
		if err := conn.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := target.prepare(ctx, config); err != nil {
			t.Fatal("prepare current restore", err)
		}
	}

	wrong := target
	wrong.proof = "changed-proof"
	if err := wrong.prepare(ctx, config); err == nil {
		t.Fatal("existing renamed database accepted with an unrelated proof")
	}
	migration := config.Copy()
	migration.User, migration.Database = "mp_media_runtime", target.target.TargetDatabase
	if conn, err := pgx.ConnectConfig(ctx, migration); err == nil {
		_ = conn.Close(ctx)
		t.Fatal("runtime could connect to the just-prepared database")
	}
	migration.User = "mp_media_migration"
	conn, err := pgx.ConnectConfig(ctx, migration)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "SET ROLE mp_media_owner"); err != nil {
		t.Fatal(err)
	}
	if err := recovery.PrepareRestore(ctx, conn, target.target); err != nil {
		t.Fatal("begin privacy replay on the selected database", err)
	}
}
