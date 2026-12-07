//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreEconomyRequiresRetainedCopyAndNeverRestoresOriginal(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "media")
	owner, asset, original, optimized, variant, manifest := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	checksum := strings.Repeat("a", 64)
	err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes,committed_bytes)
   VALUES($1,1,1,1024,100)`,
			owner,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch)
   VALUES($1,$2,'ORIGINAL',$1::uuid::text,'AVAILABLE',100,100,$3,$4)`,
			original,
			owner,
			checksum,
			db.RecoveryEpoch,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,memory_generation,
   generation,recovery_epoch,kind,filename,original_blob_id,state,manifest_id,original_available)
   VALUES($1,$2,$3,$4,1,1,1,$5,'IMAGE','test',$6,'READY',$7,true)`,
			asset,
			owner,
			uuid.NewString(),
			uuid.NewString(),
			db.RecoveryEpoch,
			original,
			manifest,
		); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE app.blob_objects SET asset_id=$2 WHERE id=$1`, original, asset)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	event := testkit.PrivacyEvent(t, owner, "media", "MEDIA_ORIGINAL_PURGE", map[string]string{
		"asset_id":           asset,
		"original_blob_id":   original,
		"variant_id":         variant,
		"manifest_id":        manifest,
		"economy_request_id": uuid.NewString(),
	})
	receipts := testkit.PrivacyManifest(t, event)
	if err := recovery.StartReplay(ctx, conn, target, receipts); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction); err == nil {
		t.Fatal("missing retained rendition accepted")
	}
	var available bool
	if err := conn.QueryRow(ctx, `SELECT original_available FROM app.physical_assets WHERE id=$1`, asset).
		Scan(&available); err != nil ||
		!available {
		t.Fatal("failed replay partially committed", err)
	}
	err = recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch,asset_id)
   VALUES($1,$2,'VARIANT',$1::uuid::text,'AVAILABLE',10,10,$3,$4,$5)`,
			optimized,
			owner,
			checksum,
			db.RecoveryEpoch,
			asset,
		); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.physical_variants(id,asset_id,generation,manifest_id,blob_id,role,mime,bytes,sha256,metadata_sanitized)
   VALUES($1,$2,1,$3,$4,'DISPLAY','image/webp',10,$5,true)`,
			variant,
			asset,
			manifest,
			optimized,
			checksum,
		)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction); err != nil {
			t.Fatal(err)
		}
	}
	if err := recovery.FinishReplay(ctx, conn, target, receipts); err != nil {
		t.Fatal(err)
	}
	var hidden, kept bool
	if err := conn.QueryRow(ctx, `SELECT NOT original_available AND economy_variant_id=$2 AND source_quality='OPTIMIZED'
  FROM app.physical_assets WHERE id=$1`, asset, variant).
		Scan(&hidden); err != nil ||
		!hidden {
		t.Fatal(hidden, err)
	}
	if err := conn.QueryRow(ctx, `SELECT state='DELETED' AND delete_claim IS NOT NULL FROM app.blob_objects WHERE id=$1`, original).
		Scan(&hidden); err != nil ||
		!hidden {
		t.Fatal(hidden, err)
	}
	if err := conn.QueryRow(ctx, `SELECT state='AVAILABLE' FROM app.blob_objects WHERE id=$1`, optimized).
		Scan(&kept); err != nil ||
		!kept {
		t.Fatal(kept, err)
	}
	purge := testkit.PrivacyEvent(t, owner, "memories", "MEDIA_PURGE", map[string]string{"asset_id": asset})
	receipts = testkit.PrivacyManifest(t, event, purge)
	if err := recovery.StartReplay(ctx, conn, target, receipts); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, purge, postgres.ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM app.blob_objects WHERE owner_id=$1 AND state<>'DELETED')`, owner).
		Scan(&hidden); err != nil ||
		!hidden {
		t.Fatal(hidden, err)
	}
}
