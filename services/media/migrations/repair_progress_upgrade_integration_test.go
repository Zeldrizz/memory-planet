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

func TestRepairProgressMigrationPreservesNonemptyJobsWithoutRewrite(t *testing.T) {
	ctx := t.Context()
	cfg := testkit.OwnedDatabase(t, "media")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "900010_owned_media_repairs.sql" {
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
	owner, job := uuid.NewString(), uuid.NewString()
	if _, err := db.Exec(ctx, `INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes) VALUES($1,1,1,4096)`, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state)
  VALUES($1,$2,'MEDIA_IMAGE','asset',$3,$4,'FAILED')`, job, owner, uuid.NewString(), "repair-upgrade:"+job); err != nil {
		t.Fatal(err)
	}
	var before, after []byte
	var originalNode, nextNode uint32
	if err := db.QueryRow(ctx, `SELECT to_jsonb(j),(SELECT relfilenode FROM pg_class WHERE oid='app.jobs'::regclass) FROM app.jobs j WHERE id=$1`, job).Scan(&before, &originalNode); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	var unset bool
	if err := db.QueryRow(ctx, `SELECT to_jsonb(j)-'repair_completed_at',repair_completed_at IS NULL,
  (SELECT relfilenode FROM pg_class WHERE oid='app.jobs'::regclass) FROM app.jobs j WHERE id=$1`, job).Scan(&after, &unset, &nextNode); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || !unset || nextNode != originalNode {
		t.Fatal("migration rewrote jobs or marked old work complete", originalNode, nextNode, unset)
	}
}
