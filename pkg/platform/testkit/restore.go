package testkit

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/recovery"
)

// ClosedRestore turns only a newly-created test database into a restore target.
// It revokes runtime CONNECT instead of disabling any guard trigger.
func ClosedRestore(t *testing.T, db OwnedDatabaseConfig, owner string) (*pgx.Conn, recovery.RestoreTarget) {

	return ClosedRestoreWithIdentity(
		t,
		db,
		owner,
		uuid.NewString(),
		uuid.NewString(),
		recovery.Fence{SetID: uuid.NewString(), Epoch: 1},
	)
}

// ClosedRestoreWithIdentity lets a cross-owner rehearsal use one recovery set,
// restore ID and epoch while every target remains a separately owned database.
func ClosedRestoreWithIdentity(
	t *testing.T,
	db OwnedDatabaseConfig,
	owner, id, epoch string,
	fence recovery.Fence,
) (*pgx.Conn, recovery.RestoreTarget) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal("restore fixture operator connection")
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	if _, err = conn.Exec(ctx, "SET ROLE "+pgx.Identifier{"mp_" + owner + "_owner"}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	var name string
	if err = conn.QueryRow(ctx, "SELECT current_database()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(
		ctx,
		"REVOKE CONNECT ON DATABASE "+pgx.Identifier{
			name,
		}.Sanitize()+" FROM "+pgx.Identifier{
			"mp_" + owner + "_runtime",
		}.Sanitize(),
	); err != nil {
		t.Fatal(err)
	}
	status, err := recovery.Change(ctx, conn, fence, true)
	if err != nil {
		t.Fatal(err)
	}
	target := recovery.RestoreTarget{ID: id, Epoch: epoch, Owner: owner,
		SourceDatabase: "mp_" + owner, TargetDatabase: name, DatabaseID: status.DatabaseID, Snapshot: fence}
	if err = recovery.PrepareRestore(ctx, conn, target); err != nil {
		t.Fatal(err)
	}
	return conn, target
}
