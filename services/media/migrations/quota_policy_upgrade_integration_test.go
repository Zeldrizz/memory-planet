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

func TestQuotaPolicyMigrationPreservesNonemptyAccountsWithoutRewrite(t *testing.T) {
	ctx := t.Context()
	cfg := testkit.OwnedDatabase(t, "media")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "900008_quota_policy_projection.sql" {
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
	if err := migration.Apply(ctx, cfg.MigrationDSN, "media", steps); err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, cfg.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	owner := uuid.NewString()
	if _, err := db.Exec(ctx, `INSERT INTO app.storage_accounts
        (owner_id,generation,identity_version,limit_bytes,override_bytes,committed_bytes,reserved_bytes,version)
        VALUES($1,3,5,8192,8192,2048,1024,43)`, owner); err != nil {
		t.Fatal(err)
	}
	var before []byte
	var node uint32
	if err := db.QueryRow(ctx, `SELECT to_jsonb(account),(SELECT relfilenode FROM pg_class WHERE oid='app.storage_accounts'::regclass)
        FROM app.storage_accounts AS account WHERE owner_id=$1`, owner).Scan(&before, &node); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	var after []byte
	var nextNode uint32
	var marker *int64
	if err := db.QueryRow(ctx, `SELECT to_jsonb(account)-'policy_applied_version',policy_applied_version,
        (SELECT relfilenode FROM pg_class WHERE oid='app.storage_accounts'::regclass)
        FROM app.storage_accounts AS account WHERE owner_id=$1`, owner).Scan(&after, &marker, &nextNode); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || marker != nil || nextNode != node {
		t.Fatal("migration changed account data or rewrote its relation", node, nextNode, marker)
	}
	var validated bool
	if err := db.QueryRow(ctx, `SELECT convalidated FROM pg_constraint WHERE conrelid='app.storage_accounts'::regclass
        AND conname='storage_accounts_policy_applied_positive'`).Scan(&validated); err != nil || validated {
		t.Fatal("migration requested a full old-account validation scan", validated, err)
	}
	if _, err := db.Exec(ctx, `UPDATE app.storage_accounts SET policy_applied_version=0 WHERE owner_id=$1`, owner); err == nil {
		t.Fatal("NOT VALID disabled checking new writes")
	}
}
