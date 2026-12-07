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

func TestUpgradePreservesExistingAssetOwnership(t *testing.T) {
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "media")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	for _, name := range []string{"000001_storage.sql", "000002_jobs.sql", "000003_upload_transfer.sql"} {
		raw, err := files.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, migration.Migration{Name: name, SQL: string(raw)})
	}
	if err := migration.Apply(ctx, cfg.MigrationDSN, "media", steps); err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, cfg.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	owner, asset, blob := uuid.NewString(), uuid.NewString(), uuid.NewString()
	if _, err = db.Exec(
		ctx,
		`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes) VALUES($1,1,1,1073741824)`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(
		ctx,
		`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,expected_bytes,recovery_epoch) VALUES($1,$2,'ORIGINAL',$3,128,$4)`,
		blob,
		owner,
		"original/"+blob,
		cfg.RecoveryEpoch,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(
		ctx,
		`INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,memory_generation,generation,recovery_epoch,kind,filename,original_blob_id)
        VALUES($1,$2,$3,$4,1,1,1,$5,'ATTACHMENT','fixture.txt',$6)`,
		asset,
		owner,
		uuid.NewString(),
		uuid.NewString(),
		cfg.RecoveryEpoch,
		blob,
	); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	var actual string
	if err = db.QueryRow(ctx, `SELECT asset_id::text FROM app.blob_objects WHERE id=$1`, blob).
		Scan(&actual); err != nil ||
		actual != asset {
		t.Fatal("existing immutable blob lost its owner", actual, err)
	}
}
