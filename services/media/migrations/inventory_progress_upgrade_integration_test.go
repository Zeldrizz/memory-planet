//go:build integration

package migrations

import (
	"bytes"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/platform/events"
	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestInventoryProgressMigrationPreservesNonemptyCursorWithoutRewrite(t *testing.T) {
	ctx := t.Context()
	cfg := testkit.OwnedDatabase(t, "media")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "900011_inventory_page_progress.sql" {
			continue
		}
		raw, err := files.ReadFile(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, migration.Migration{Name: entry.Name(), SQL: string(raw)})
	}
	steps = append(steps, migration.Migration{Name: "900000_shard_routes.sql", SQL: shards.Schema},
		migration.Migration{Name: "900001_shard_global.sql", SQL: shards.GlobalSchema},
		migration.Migration{Name: "900002_shard_batch.sql", SQL: shards.BatchSchema},
		migration.Migration{Name: "900006_shard_control.sql", SQL: shards.ControlSchema},
		migration.Migration{Name: "910000_transport_owners.sql", SQL: events.OwnerSchema})
	if err := migration.Apply(ctx, cfg.MigrationDSN, "media", steps, policyBeforeRuntimeActivation()); err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, cfg.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	lease, epoch := uuid.NewString(), cfg.RecoveryEpoch
	if _, err := db.Exec(ctx, `INSERT INTO app.inventory_cursors(kind,cursor,recovery_epoch,lease_token,lease_until)
      VALUES('OBJECTS','opaque-provider-cursor',$1,$2,clock_timestamp()+interval '90 seconds')`, epoch, lease); err != nil {
		t.Fatal(err)
	}
	var before, after []byte
	var originalNode, nextNode uint32
	if err := db.QueryRow(ctx, `SELECT to_jsonb(j),(SELECT relfilenode FROM pg_class WHERE oid='app.inventory_cursors'::regclass) FROM app.inventory_cursors j WHERE kind='OBJECTS'`).Scan(&before, &originalNode); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	var unset bool
	if err := db.QueryRow(ctx, `SELECT to_jsonb(j)-'pending_page'-'next_cursor'-'page_position',pending_page IS NULL AND next_cursor='' AND page_position=0,
  (SELECT relfilenode FROM pg_class WHERE oid='app.inventory_cursors'::regclass) FROM app.inventory_cursors j WHERE kind='OBJECTS'`).Scan(&after, &unset, &nextNode); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || !unset || nextNode != originalNode {
		t.Fatal("migration rewrote cursor or invented completed work", originalNode, nextNode, unset)
	}
}
