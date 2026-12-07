//go:build integration

package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/testkit"
)

func TestRestoreAppliedEconomyRevalidatesReceiptAndRetainedBytes(t *testing.T) {
	t.Run("current", func(t *testing.T) { checkRestoredEconomy(t, false) })
	t.Run("legacy", func(t *testing.T) { checkRestoredEconomy(t, true) })
}

func checkRestoredEconomy(t *testing.T, legacy bool) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "media")
	owner, asset, memory, upload := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	original, retained, variant, manifest := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	checksum := strings.Repeat("a", 64)
	admission := economy.Admission{
		ID:         uuid.NewString(),
		Version:    2,
		VariantID:  variant,
		ManifestID: manifest,
		Fence: attachments.Fence{
			OwnerID:          owner,
			AssetID:          asset,
			MemoryID:         memory,
			UploadID:         upload,
			OwnerGeneration:  1,
			MemoryGeneration: 1,
			AssetGeneration:  1,
			RecoveryEpoch:    db.RecoveryEpoch,
		},
	}
	event := testkit.PrivacyEvent(t, owner, "media", "MEDIA_ORIGINAL_PURGE", map[string]string{
		"asset_id":           asset,
		"original_blob_id":   original,
		"variant_id":         variant,
		"manifest_id":        manifest,
		"economy_request_id": admission.ID,
	})
	if legacy {
		targets := map[string]string{"asset_id": asset, "original_blob_id": original, "variant_id": variant}
		event.Intent.Targets, _ = json.Marshal(targets)
		event.Intent.Producer = ""
		event.Intent.Generation = 0
		raw, err := json.Marshal(event.Intent)
		if err != nil {
			t.Fatal(err)
		}
		keys := securetoken.Keyring{Current: "legacy", Keys: map[string][]byte{"legacy": make([]byte, 32)}}
		ciphertext, err := keys.Seal(raw, "memory-planet/privacy/v1")
		if err != nil {
			t.Fatal(err)
		}
		envelope := privacy.Envelope{
			ID:         event.Intent.ID,
			KeyID:      "legacy",
			Digest:     privacy.HexHash(raw),
			Ciphertext: ciphertext,
		}
		if _, err = privacysink.Decrypt(keys, envelope); err != nil {
			t.Fatal(err)
		}
		event.RawEnvelope, err = envelope.Encode()
		if err != nil {
			t.Fatal(err)
		}
		event.SchemaVersion = 0
		event.Receipt.Reference = privacy.HexHash(event.RawEnvelope)
	}
	apply := func(fn func(pgx.Tx) error) {
		t.Helper()
		if err := recovery.InRestoreTx(ctx, conn, target, fn); err != nil {
			t.Fatal(err)
		}
	}
	mutate := func(sql string, args ...any) {
		t.Helper()
		apply(func(tx pgx.Tx) error { _, err := tx.Exec(ctx, sql, args...); return err })
	}
	mutate(
		`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes) VALUES($1,1,1,1024)`,
		owner,
	)
	for i, id := range []string{original, retained} {
		purpose, size := "ORIGINAL", int64(100)
		if i == 1 {
			purpose, size = "VARIANT", 10
		}
		mutate(
			`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch)
 VALUES($1,$2,$3,$1::uuid::text,'AVAILABLE',$4,$4,$5,$6)`,
			id,
			owner,
			purpose,
			size,
			checksum,
			db.RecoveryEpoch,
		)
	}
	mutate(
		`INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,memory_generation,generation,recovery_epoch,kind,filename,original_blob_id,state,manifest_id,original_available)
 VALUES($1,$2,$3,$4,1,1,1,$5,'IMAGE','saved.png',$6,'READY',$7,true)`,
		asset,
		owner,
		memory,
		upload,
		db.RecoveryEpoch,
		original,
		manifest,
	)
	mutate(`UPDATE app.blob_objects SET asset_id=$1 WHERE owner_id=$2`, asset, owner)
	mutate(
		`INSERT INTO app.physical_variants(id,asset_id,generation,manifest_id,blob_id,role,mime,bytes,sha256,metadata_sanitized)
 VALUES($1,$2,1,$3,$4,'DISPLAY','image/webp',10,$5,true)`,
		variant,
		asset,
		manifest,
		retained,
		checksum,
	)
	var envelope privacy.Envelope
	if err := json.Unmarshal(event.RawEnvelope, &envelope); err != nil {
		t.Fatal(err)
	}
	mutate(`INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,envelope,envelope_hash)
 VALUES($1,$2,'MEDIA_ORIGINAL_PURGE',$3,$4,$5,$6)`, event.Intent.ID, owner, event.Intent.Targets, envelope.Digest, event.RawEnvelope, event.Receipt.Reference)
	digest := (wire.EconomyAdmission{Admission: admission}).Hash()
	hash, err := hex.DecodeString(digest)
	if err != nil {
		t.Fatal(err)
	}
	receipt := economy.Receipt{ID: admission.ID, AdmissionHash: digest}
	mutate(
		`INSERT INTO app.economy_commands(id,owner_id,admission_hash,receipt,recovery_epoch) VALUES($1,$2,$3,$4,$5)`,
		admission.ID,
		owner,
		hash,
		receipt,
		db.RecoveryEpoch,
	)
	mutate(
		`INSERT INTO app.economy_requests(id,owner_id,asset_id,admission,admission_hash,variant_id,original_blob_id,manifest_id,generation,memory_generation,owner_generation,recovery_epoch,state,privacy_intent_id)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,1,1,1,$9,'APPLIED',$10)`,
		admission.ID,
		owner,
		asset,
		admission,
		hash,
		variant,
		original,
		manifest,
		db.RecoveryEpoch,
		event.Intent.ID,
	)
	journal := testkit.PrivacyManifest(t, event)
	if err := recovery.StartReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, event, ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	storage := wire.StorageTarget{
		RestoreID:    target.ID,
		SourceBucket: "source-fixture",
		TargetBucket: "target-fixture",
	}
	apply(func(tx pgx.Tx) error {
		page, err := RestoreObjectsPage(ctx, tx, storage, "")
		if err != nil {
			return err
		}
		if len(page.Items) != 1 || page.Items[0].BlobID != retained {
			t.Fatal("original entered restore inventory")
		}
		item := page.Items[0]
		if ok, err := ClaimRestoreWrite(ctx, tx, storage, item); err != nil || !ok {
			t.Fatal("claim", err)
		}
		if err = AcknowledgeRestoreObjects(
			ctx,
			tx,
			storage,
			[]wire.ObjectReceipt{{BlobID: retained, TargetKey: item.TargetKey, Bytes: 10, SHA256: checksum}},
		); err != nil {
			return err
		}
		if err = CompleteRestoreObjects(ctx, tx, storage); err != nil {
			return err
		}
		return ReconcileRestoreTransfers(ctx, tx, storage)
	})
	check := func(ok bool) {
		t.Helper()
		err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
			stamp, err := recovery.CurrentStamp(ctx, tx)
			if err != nil {
				return err
			}
			return verifyEconomyRequests(ctx, tx, stamp)
		})
		if (err == nil) != ok {
			t.Fatal("applied economy validation", ok, err)
		}
	}
	check(true)
	check(true)
	if !legacy {
		mutate(`UPDATE app.privacy_intents SET targets=targets-'manifest_id' WHERE id=$1`, event.Intent.ID)
		check(false)
		mutate(`UPDATE app.privacy_intents SET targets=$2 WHERE id=$1`, event.Intent.ID, event.Intent.Targets)
	}
	mutate(`UPDATE app.blob_objects SET actual_bytes=9 WHERE id=$1`, retained)
	check(false)
	mutate(`UPDATE app.blob_objects SET actual_bytes=10 WHERE id=$1`, retained)
	mutate(`DELETE FROM app.privacy_replays WHERE event_id=$1`, event.Intent.ID)
	check(false)
	mutate(
		`INSERT INTO app.privacy_replays(event_id,envelope_digest) VALUES($1,$2)`,
		event.Intent.ID,
		event.Receipt.Reference,
	)
	mutate(
		`UPDATE app.privacy_intents SET targets=jsonb_set(targets,'{variant_id}',to_jsonb($2::text)) WHERE id=$1`,
		event.Intent.ID,
		uuid.NewString(),
	)
	check(false)
	mutate(`UPDATE app.privacy_intents SET targets=$2 WHERE id=$1`, event.Intent.ID, event.Intent.Targets)
	mutate(
		`UPDATE app.blob_objects SET state='AVAILABLE',accounted_bytes=100,delete_claim=NULL WHERE id=$1`,
		original,
	)
	check(false)
	mutate(
		`UPDATE app.blob_objects SET state='DELETED',accounted_bytes=0,delete_claim=$2 WHERE id=$1`,
		original,
		event.Intent.ID,
	)
	check(true)
	// A later verified whole-asset purge dominates the retained-copy obligation.
	purge := testkit.PrivacyEvent(t, owner, "memories", "MEDIA_PURGE", map[string]string{"asset_id": asset})
	journal = testkit.PrivacyManifest(t, event, purge)
	if err := recovery.StartReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, purge, ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	check(true)
}
