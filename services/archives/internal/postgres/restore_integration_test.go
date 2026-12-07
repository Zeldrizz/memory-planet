//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/postgres"
	"memoryplanet/archives/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreRevokesDerivedContentAndDeletionTombstone(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "archives")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "archives")
	owner, workflow := uuid.NewString(), uuid.NewString()
	err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.owners(id,generation,identity_version) VALUES($1,1,1)`,
			owner,
		); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.workflows(id,owner_id,kind,owner_generation,recovery_epoch,state,output)
   VALUES($1,$2,'EXPORT',1,$3,'READY','{"blob_id":"old"}')`,
			workflow,
			owner,
			db.RecoveryEpoch,
		)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	event := testkit.PrivacyEvent(
		t,
		owner,
		"memories",
		"MEMORY_PRIVATE",
		map[string]string{"memory_id": uuid.NewString()},
	)
	manifest := testkit.PrivacyManifest(t, event)
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction); err != nil {
			t.Fatal(err)
		}
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT closed AND state='CANCELLED' AND output IS NULL FROM app.workflows WHERE owner_id=$1`, owner).
		Scan(&ok); err != nil ||
		!ok {
		t.Fatal(ok, err)
	}
	deleted := testkit.PrivacyEvent(
		t,
		owner,
		"identity",
		"ACCOUNT_DELETE",
		map[string]string{"owner_id": owner},
	)
	manifest = testkit.PrivacyManifest(t, event, deleted)
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, deleted, postgres.ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT tombstoned FROM app.owners WHERE id=$1`, owner).
		Scan(&ok); err != nil ||
		!ok {
		t.Fatal(ok, err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
}
