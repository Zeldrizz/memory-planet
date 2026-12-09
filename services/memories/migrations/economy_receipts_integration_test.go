//go:build integration

package migrations

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/events"
	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestEconomyReceiptUpgradeDoesNotInventPhysicalHistory(t *testing.T) {
	ctx := t.Context()
	db := testkit.OwnedDatabase(t, "memories")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "900011_economy_physical_receipts.sql" {
			continue
		}
		raw, err := files.ReadFile(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, migration.Migration{Name: entry.Name(), SQL: string(raw)})
	}
	steps = append(steps,
		migration.Migration{Name: "900000_shard_routes.sql", SQL: shards.Schema},
		migration.Migration{Name: "900001_shard_global.sql", SQL: shards.GlobalSchema},
		migration.Migration{Name: "900002_shard_batch.sql", SQL: shards.BatchSchema},
		migration.Migration{Name: "900006_prepared_participants.sql", SQL: shards.PreparedSchema},
		migration.Migration{Name: "910000_transport_owners.sql", SQL: events.OwnerSchema},
	)
	if err = migration.Apply(ctx, db.MigrationDSN, "memories", steps); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err = conn.Exec(ctx, `SET ROLE mp_memories_owner`); err != nil {
		t.Fatal(err)
	}
	owner, category, memory, asset := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	for _, step := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO app.subjects(id,state,generation,version) VALUES($1,'ACTIVE',1,1)`, []any{owner}},
		{`INSERT INTO app.access_categories(id,owner_id,name,normalized_name) VALUES($1,$2,'Private','private')`, []any{category, owner}},
		{`INSERT INTO app.memories(id,owner_id,access_category_id,title) VALUES($1,$2,$3,'Preserved')`, []any{memory, owner, category}},
		{`INSERT INTO app.attachment_slots(id,owner_id,memory_id,state,kind,display_name,position,memory_generation,owner_generation)
          VALUES($1,$2,$3,'READY','IMAGE','original',0,1,1)`, []any{asset, owner, memory}},
	} {
		if _, err = conn.Exec(ctx, step.sql, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	ids := []string{}
	for _, code := range []string{"", "state_conflict", "resource_not_found"} {
		a := economy.Admission{ID: uuid.NewString(), Fence: attachments.Fence{OwnerID: owner, AssetID: asset}}
		raw, _ := json.Marshal(a)
		r := economy.Receipt{ID: a.ID, AdmissionHash: privacy.HexHash(raw), ErrorCode: code}
		state := "FAILED"
		if code == "" {
			state = "SUCCEEDED"
		}
		if _, err = conn.Exec(ctx, `INSERT INTO app.economy_commands(id,asset_id,owner_id,admission,admission_hash,state,receipt,completed_at)
          VALUES($1,$2,$3,$4,$5,$6,$7,now())`, a.ID, asset, owner, raw, r.AdmissionHash, state, r); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, a.ID)
	}
	// One finished job is retained; the others must be created by the upgrade.
	if _, err = conn.Exec(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state)
      VALUES($1,'ECONOMY_COMMAND','economy_command',$2,$3,'SUCCEEDED')`, owner, ids[0], "economy-command:"+ids[0]); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = Apply(ctx, db.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		var source, state string
		var physical []byte
		var jobs int
		if err = conn.QueryRow(ctx, `SELECT e.receipt_source,e.physical_receipt,j.state,(SELECT count(*) FROM app.jobs x WHERE x.aggregate_id=e.id AND x.kind='ECONOMY_COMMAND')
           FROM app.economy_commands e JOIN app.jobs j ON j.aggregate_id=e.id AND j.kind='ECONOMY_COMMAND' WHERE e.id=$1`, id).Scan(&source, &physical, &state, &jobs); err != nil || source != "LEGACY" || len(physical) != 0 || state != "PENDING" || jobs != 1 {
			t.Fatal("upgrade guessed history or duplicated recovery jobs", source, string(physical), state, jobs, err)
		}
	}
}
