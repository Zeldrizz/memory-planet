//go:build integration

package migrations

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/events"
	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/testkit"
)

func TestAttributionUpgradePreservesOwnersAndUnknownHistory(t *testing.T) {
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "memories")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "000042_memory_attribution.sql" {
			continue
		}
		source, err := files.ReadFile(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, migration.Migration{Name: entry.Name(), SQL: string(source)})
	}
	// The historic schema predates current transport functions. Full Apply
	// below reconciles the complete current runtime privilege inventory.
	if err = migration.Apply(ctx, cfg.MigrationDSN, "memories", steps); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, cfg.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err = conn.Exec(ctx, `SET ROLE mp_memories_owner`); err != nil {
		t.Fatal(err)
	}
	owner, author, category, known, unknown := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, id := range []string{owner, author} {
		if _, err = conn.Exec(ctx, `INSERT INTO app.subjects(id,state,generation,version) VALUES($1,'ACTIVE',1,1)`, id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = conn.Exec(ctx, `INSERT INTO app.access_categories(id,owner_id,name,normalized_name) VALUES($1,$2,'Private','private')`, category, owner); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{known, unknown} {
		if _, err = conn.Exec(ctx, `INSERT INTO app.memories(id,owner_id,access_category_id,title) VALUES($1,$2,$3,'Preserved')`, id, owner, category); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = conn.Exec(ctx, `INSERT INTO app.audit_events(owner_id,actor_id,action,entity_type,entity_id,entity_version)
        VALUES($1,$2,'memory.created','memory',$3,1)`, author, author, known); err != nil {
		t.Fatal(err)
	}
	// Reproduce a storage-owner transfer: the creation event remains with its
	// original actor even though the memory is now owned by someone else.
	for range 2 {
		if err = Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{known, unknown} {
		var actualOwner, title string
		var createdBy *string
		if err = conn.QueryRow(ctx, `SELECT owner_id::text,created_by::text,title FROM app.memories WHERE id=$1`, id).Scan(&actualOwner, &createdBy, &title); err != nil {
			t.Fatal(err)
		}
		if actualOwner != owner || title != "Preserved" {
			t.Fatal("upgrade changed ownership or content")
		}
		if id == known && (createdBy == nil || *createdBy != author) {
			t.Fatal("original author lost during owner transfer")
		}
		if id == unknown && createdBy != nil {
			t.Fatal("missing authorship was guessed")
		}
	}
}
