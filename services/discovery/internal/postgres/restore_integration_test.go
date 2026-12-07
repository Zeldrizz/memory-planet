//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/discovery/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreRevokesDerivedContentAndDeletionTombstone(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "discovery")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "discovery")
	owner, workflow := uuid.NewString(), uuid.NewString()
	err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.owner_segments(owner_id,generation,desired_revision,revision,current_build,dirty)
   VALUES($1,1,1,1,$2,false)`,
			owner,
			workflow,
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
	if err := conn.QueryRow(ctx, `SELECT dirty AND current_build IS NULL FROM app.owner_segments WHERE owner_id=$1`, owner).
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
	if err := conn.QueryRow(ctx, `SELECT tombstoned AND current_build IS NULL FROM app.owner_segments WHERE owner_id=$1`, owner).
		Scan(&ok); err != nil ||
		!ok {
		t.Fatal(ok, err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
}
