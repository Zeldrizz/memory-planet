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

func TestRetiredInventoryMigrationPreservesPermanentNegativesWithoutRewrite(t *testing.T) {
	ctx := t.Context()
	cfg := testkit.OwnedDatabase(t, "media")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "900012_retired_inventory_schedule.sql" {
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
	owner, object, token := uuid.NewString(), uuid.NewString(), uuid.NewString()
	if _, err := db.Exec(ctx, `INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes) VALUES($1,1,1,4096)`, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,recovery_epoch,delete_claim,deleted_at)
        VALUES($1,$2,'ORIGINAL','historical/'||$1::uuid::text,'DELETED',10,10,$3,$4,now())`, object, owner, cfg.RecoveryEpoch, token); err != nil {
		t.Fatal(err)
	}
	var before, after []byte
	var originalNode, nextNode uint32
	if err := db.QueryRow(ctx, `SELECT to_jsonb(j),(SELECT relfilenode FROM pg_class WHERE oid='app.blob_objects'::regclass) FROM app.blob_objects j WHERE id=$1`, object).Scan(&before, &originalNode); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	var unset bool
	if err := db.QueryRow(ctx, `SELECT to_jsonb(j)-'inventory_due_at',inventory_due_at='-infinity'::timestamptz,
  (SELECT relfilenode FROM pg_class WHERE oid='app.blob_objects'::regclass) FROM app.blob_objects j WHERE id=$1`, object).Scan(&after, &unset, &nextNode); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || !unset || nextNode != originalNode {
		t.Fatal("migration rewrote permanent negatives or postponed their first inventory", originalNode, nextNode, unset)
	}
}
