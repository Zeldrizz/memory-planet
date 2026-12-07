//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreTransfersPreserveVerifiedOriginalsAndSettleOnce(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "media")
	storage := wire.StorageTarget{
		RestoreID:    target.ID,
		SourceBucket: "source-fixture",
		TargetBucket: "target-fixture",
	}
	inTx := func(fn func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, conn, target, fn) }
	owner, memory, manifest := uuid.NewString(), uuid.NewString(), uuid.NewString()
	checksum := strings.Repeat("a", 64)
	type item struct {
		id, blob, upload, state string
		size                    int64
	}
	items := []item{{uuid.NewString(), uuid.NewString(), uuid.NewString(), "READY", 128},
		{uuid.NewString(), uuid.NewString(), uuid.NewString(), "PROCESSING", 64},
		{uuid.NewString(), uuid.NewString(), uuid.NewString(), "AWAITING_UPLOAD", 256},
		{uuid.NewString(), uuid.NewString(), uuid.NewString(), "PURGING", 256}}
	workflow := uuid.NewString()
	if err := inTx(func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes,committed_bytes,reserved_bytes)
   VALUES($1,1,1,10,128,370)`,
			owner,
		); err != nil {
			return err
		}
		for _, it := range items {
			state := "AVAILABLE"
			if it.state == "AWAITING_UPLOAD" {
				state = "RESERVED"
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.blob_objects(id,owner_id,asset_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch)
    VALUES($1,$2,$3,'ORIGINAL','old/'||$1::uuid::text,$4::text,$5::bigint,CASE WHEN $4='AVAILABLE' THEN $5::bigint ELSE NULL END,CASE WHEN $4='AVAILABLE' THEN $6::text ELSE NULL END,$7)`,
				it.blob,
				owner,
				it.id,
				state,
				it.size,
				checksum,
				db.RecoveryEpoch,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.physical_assets(id,owner_id,memory_id,upload_id,owner_generation,memory_generation,generation,recovery_epoch,
    kind,filename,original_blob_id,state,manifest_id,original_available)
    VALUES($1,$2,$3,$4,1,1,1,$5,'ATTACHMENT','fixture.txt',$6,$7,CASE WHEN $7='READY' THEN $8::uuid ELSE NULL END,$7='READY')`,
				it.id,
				owner,
				memory,
				it.upload,
				db.RecoveryEpoch,
				it.blob,
				it.state,
				manifest,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.upload_sessions(id,owner_id,asset_id,blob_id,preparation,preparation_hash,expected_bytes,
    reservation_bytes,reservation_settled,part_count,storage_id,state)
    VALUES($1,$2,$3,$4,'{}',$5,$6,$6,$7,1,'old-multipart',CASE WHEN $7 THEN 'STORED' ELSE 'UPLOADING' END)`,
				it.upload,
				owner,
				it.id,
				it.blob,
				make([]byte, 32),
				it.size,
				it.state == "READY",
			); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.physical_variants(id,asset_id,generation,manifest_id,blob_id,role,mime,bytes,sha256,metadata_sanitized)
   VALUES($1,$2,1,$3,$4,'DOWNLOAD','text/plain',128,$5,true)`,
			uuid.NewString(),
			items[0].id,
			manifest,
			items[0].blob,
			checksum,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.archive_workflows(id,owner_id,kind,generation,owner_generation,recovery_epoch,state,requested_bytes,reserved_bytes)
   VALUES($1,$2,'IMPORT',1,1,$3,'ACTIVE',1000,1000)`,
			workflow,
			owner,
			db.RecoveryEpoch,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.import_item_budgets(workflow_id,item_key,owner_id,request_hash,reserved_bytes,remaining_bytes)
   VALUES($1,$2,$3,$4,50,50)`,
			workflow,
			uuid.NewString(),
			owner,
			make([]byte, 32),
		); err != nil {
			return err
		}
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,lease_token,lease_until)
   VALUES($1,'MEDIA_ATTACHMENT','asset',$2,'fixture','RUNNING',$3,now()+interval '1 hour')`,
			owner,
			items[1].id,
			uuid.NewString(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	journal := testkit.PrivacyManifest(t)
	if err := recovery.StartReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.ReconcileRestoreTransfers(ctx, tx, storage) },
	); err == nil {
		t.Fatal("reconciled before copying")
	}
	if err := inTx(func(tx pgx.Tx) error {
		page, err := postgres.RestoreObjectsPage(ctx, tx, storage, "")
		if err != nil {
			return err
		}
		if len(page.Items) != 2 {
			t.Fatal("unverified staged bytes copied")
		}
		var receipts []wire.ObjectReceipt
		for _, o := range page.Items {
			allowed, err := postgres.ClaimRestoreWrite(ctx, tx, storage, o)
			if err != nil {
				return err
			}
			if !allowed {
				t.Fatal("claim denied")
			}
			receipts = append(
				receipts,
				wire.ObjectReceipt{
					BlobID:    o.BlobID,
					TargetKey: o.TargetKey,
					Bytes:     o.Bytes,
					SHA256:    o.SHA256,
				},
			)
		}
		if err = postgres.AcknowledgeRestoreObjects(ctx, tx, storage, receipts); err != nil {
			return err
		}
		return postgres.CompleteRestoreObjects(ctx, tx, storage)
	}); err != nil {
		t.Fatal(err)
	}
	// A damaged READY descriptor must roll back the entire reconciliation.
	if err := inTx(func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.physical_variants SET bytes=129 WHERE manifest_id=$1`, manifest)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.ReconcileRestoreTransfers(ctx, tx, storage) },
	); err == nil {
		t.Fatal("damaged READY descriptor accepted")
	}
	var unchanged bool
	if err := conn.QueryRow(ctx, `SELECT committed_bytes=128 AND reserved_bytes=370 FROM app.storage_accounts WHERE owner_id=$1`, owner).
		Scan(&unchanged); err != nil ||
		!unchanged {
		t.Fatal("failed reconciliation changed quota", err)
	}
	if err := inTx(func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE app.physical_variants SET bytes=128 WHERE manifest_id=$1`, manifest)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var version int64
	for round := range 2 {
		if err := inTx(
			func(tx pgx.Tx) error { return postgres.ReconcileRestoreTransfers(ctx, tx, storage) },
		); err != nil {
			t.Fatal(err)
		}
		var committed, reserved, current int64
		if err := conn.QueryRow(ctx, `SELECT committed_bytes,reserved_bytes,version FROM app.storage_accounts WHERE owner_id=$1`, owner).
			Scan(&committed, &reserved, &current); err != nil {
			t.Fatal(err)
		}
		if committed != 192 || reserved != 50 {
			t.Fatal("quota ledger mismatch", committed, reserved)
		}
		if round > 0 && current != version {
			t.Fatal("repeat settled quota twice")
		}
		version = current
	}
	for i, want := range []string{"READY", "FAILED", "CANCELLED", "PURGING"} {
		var status string
		var original bool
		if err := conn.QueryRow(ctx, `SELECT state,original_available FROM app.physical_assets WHERE id=$1`, items[i].id).
			Scan(&status, &original); err != nil {
			t.Fatal(err)
		}
		if status != want || original != (i < 2) {
			t.Fatal("verified original lost or staged original admitted", status, original)
		}
	}
	// Transfer reconciliation changes current states, but must preserve enough
	// evidence to distinguish loss of an unfinished PUT from an explicit deletion.
	var stamp wire.Stamp
	if err := inTx(
		func(tx pgx.Tx) error { var err error; stamp, err = recovery.CurrentStamp(ctx, tx); return err },
	); err != nil {
		t.Fatal(err)
	}
	for n, it := range items {
		var provenance bool
		if err := conn.QueryRow(ctx, `SELECT owner_id=$3 AND memory_id=$4 AND upload_id=$5 AND state=$6 FROM app.restore_transfer_sources
 WHERE restore_id=$1 AND asset_id=$2`, target.ID, it.id, owner, memory, it.upload, it.state).
			Scan(&provenance); err != nil ||
			!provenance {
			t.Fatal("source lifecycle was overwritten", err)
		}
		logical := wire.LogicalAttachment{
			Stamp:       stamp,
			Version:     1,
			State:       it.state,
			MemoryState: "DRAFT",
			Kind:        "ATTACHMENT",
			Fence: attachments.Fence{
				AssetID:          it.id,
				OwnerID:          owner,
				MemoryID:         memory,
				UploadID:         it.upload,
				AssetGeneration:  1,
				MemoryGeneration: 1,
				OwnerGeneration:  1,
				RecoveryEpoch:    stamp.Epoch,
			},
		}
		var resolved wire.AttachmentResolution
		if err := inTx(func(tx pgx.Tx) error {
			var err error
			resolved, err = postgres.ReconcileRestoreAttachment(ctx, tx, logical)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		want := []string{"RETAINED", "RETAINED", "INTERRUPTED", "REMOVED"}[n]
		if resolved.Continuation != want {
			t.Fatal("wrong continuation after transfer recovery", n, resolved.Continuation)
		}
	}
	var unsafe bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.upload_sessions WHERE storage_id IS NOT NULL OR NOT reservation_settled)
 OR EXISTS(SELECT 1 FROM app.jobs WHERE lease_token IS NOT NULL OR state IN ('PENDING','RUNNING','RETRY_WAIT'))
 OR EXISTS(SELECT 1 FROM app.blob_objects WHERE object_key LIKE 'old/%')`).
		Scan(&unsafe); err != nil ||
		unsafe {
		t.Fatal("old transfer still executable", err)
	}
	if err := recovery.Ready(ctx, conn); err == nil {
		t.Fatal("transfer reconciliation opened application")
	}
}
