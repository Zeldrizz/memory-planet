//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreObjectPlanReceiptsAndPrivateNamespace(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "media")
	storage := wire.StorageTarget{
		RestoreID:    target.ID,
		SourceBucket: "original-fixture",
		TargetBucket: "restore-fixture",
	}
	owner, kept, deleted := uuid.NewString(), uuid.NewString(), uuid.NewString()
	checksum := strings.Repeat("a", 64)
	inTx := func(fn func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, conn, target, fn) }
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.PlanRestoreObjects(ctx, tx, storage) },
	); err == nil {
		t.Fatal("copy before privacy verification")
	}
	if err := inTx(func(tx pgx.Tx) error {
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.storage_accounts(owner_id,generation,identity_version,limit_bytes)
   VALUES($1,1,1,1024)`,
			owner,
		); err != nil {
			return err
		}
		for _, id := range []string{kept, deleted} {
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch)
    VALUES($1,$2,'ORIGINAL','old/'||$1::uuid::text,'AVAILABLE',10,10,$3,$4)`,
				id,
				owner,
				checksum,
				db.RecoveryEpoch,
			); err != nil {
				return err
			}
		}
		_, err := tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='DELETED',delete_claim=$2,deleted_at=now() WHERE id=$1`,
			deleted,
			uuid.NewString(),
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	manifest := testkit.PrivacyManifest(t)
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	// Historical restore receipts must neither block the new plan nor be
	// overwritten by its completion. No physical source object is touched here.
	priorID := uuid.NewString()
	if err := inTx(func(tx pgx.Tx) error {
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.restore_storage(restore_id,source_bucket,target_bucket,journal_digest,verified_at)
 VALUES($1,'first-source','original-fixture',repeat('b',64),'2026-01-01Z'::timestamptz)`,
			priorID,
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var page wire.ObjectPage
	if err := inTx(func(tx pgx.Tx) error {
		var err error
		page, err = postgres.RestoreObjectsPage(ctx, tx, storage, "")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].BlobID != kept || page.Items[0].TargetKey != storage.Key(kept) {
		t.Fatal("invalid retained inventory")
	}
	changed := storage
	changed.TargetBucket = "different-fixture"
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.PlanRestoreObjects(ctx, tx, changed) },
	); err == nil {
		t.Fatal("target changed on retry")
	}
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.CompleteRestoreObjects(ctx, tx, storage) },
	); err == nil {
		t.Fatal("unverified destination accepted")
	}
	receipt := wire.ObjectReceipt{BlobID: kept, TargetKey: storage.Key(kept), Bytes: 10, SHA256: checksum}
	wrong := receipt
	wrong.SHA256 = strings.Repeat("b", 64)
	if err := inTx(func(tx pgx.Tx) error {
		return postgres.AcknowledgeRestoreObjects(ctx, tx, storage, []wire.ObjectReceipt{wrong})
	}); err == nil {
		t.Fatal("checksum mismatch accepted")
	}
	if err := inTx(func(tx pgx.Tx) error {
		return postgres.AcknowledgeRestoreObjects(ctx, tx, changed, []wire.ObjectReceipt{receipt})
	}); err == nil {
		t.Fatal("receipt from wrong bucket accepted")
	}
	if err := inTx(func(tx pgx.Tx) error {
		allowed, err := postgres.ClaimRestoreWrite(ctx, tx, storage, page.Items[0])
		if err == nil && !allowed {
			t.Fatal("initial claim denied")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// Simultaneous retries must not obtain another physical write admission.
	var allowedCount atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			other, err := pgx.Connect(ctx, db.MigrationDSN)
			if err != nil {
				t.Error(err)
				return
			}
			defer other.Close(ctx)
			err = recovery.InRestoreTx(ctx, other, target, func(tx pgx.Tx) error {
				allowed, err := postgres.ClaimRestoreWrite(ctx, tx, storage, page.Items[0])
				if allowed {
					allowedCount.Add(1)
				}
				return err
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if allowedCount.Load() != 0 {
		t.Fatal("duplicate physical write admission")
	}
	first := page.Items[0]
	var replacement wire.Object
	if err := inTx(func(tx pgx.Tx) error {
		var err error
		replacement, err = postgres.RetryRestoreObject(ctx, tx, storage, first)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if replacement.TargetKey == first.TargetKey || !storage.OwnsKey(kept, replacement.TargetKey) {
		t.Fatal("attempt key reused")
	}
	if err := inTx(func(tx pgx.Tx) error {
		repeated, err := postgres.RetryRestoreObject(ctx, tx, storage, first)
		if err == nil && repeated != replacement {
			t.Fatal("retry request not idempotent")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := inTx(func(tx pgx.Tx) error {
		return postgres.AcknowledgeRestoreObjects(ctx, tx, storage, []wire.ObjectReceipt{receipt})
	}); err == nil {
		t.Fatal("late receipt accepted")
	}
	if err := inTx(func(tx pgx.Tx) error {
		allowed, err := postgres.ClaimRestoreWrite(ctx, tx, storage, first)
		if allowed {
			t.Fatal("abandoned attempt admitted")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := inTx(func(tx pgx.Tx) error {
		allowed, err := postgres.ClaimRestoreWrite(ctx, tx, storage, replacement)
		if err == nil && !allowed {
			t.Fatal("replacement not admitted")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	receipt.TargetKey = replacement.TargetKey

	for range 2 {
		if err := inTx(func(tx pgx.Tx) error {
			return postgres.AcknowledgeRestoreObjects(ctx, tx, storage, []wire.ObjectReceipt{receipt})
		}); err != nil {
			t.Fatal(err)
		}
		if err := inTx(
			func(tx pgx.Tx) error { return postgres.CompleteRestoreObjects(ctx, tx, storage) },
		); err != nil {
			t.Fatal(err)
		}
	}
	var preserved bool
	if err := conn.QueryRow(ctx, `SELECT verified_at='2026-01-01Z'::timestamptz AND journal_digest=repeat('b',64)
 FROM app.restore_storage WHERE restore_id=$1`, priorID).
		Scan(&preserved); err != nil ||
		!preserved {
		t.Fatal("old storage proof changed", err)
	}
	var key, epoch string
	if err := conn.QueryRow(ctx, `SELECT object_key,recovery_epoch::text FROM app.blob_objects WHERE id=$1`, kept).
		Scan(&key, &epoch); err != nil ||
		key != replacement.TargetKey ||
		epoch != target.Epoch {
		t.Fatal("key mapping not committed", err)
	}
	if err := recovery.Ready(ctx, conn); err == nil {
		t.Fatal("copy alone opened application")
	}
	assertAbandonedCopyCleanup(t, ctx, conn, target, storage, first, replacement)
	laterOwner := uuid.NewString()
	later := testkit.PrivacyEvent(
		t,
		laterOwner,
		"identity",
		"ACCOUNT_DELETE",
		map[string]string{"owner_id": laterOwner},
	)
	newer := testkit.PrivacyManifest(t, later)
	if err := recovery.StartReplay(ctx, conn, target, newer); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, later, postgres.ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, newer); err != nil {
		t.Fatal(err)
	}
	if err := inTx(
		func(tx pgx.Tx) error { return postgres.CompleteRestoreObjects(ctx, tx, storage) },
	); err == nil {
		t.Fatal("journal changed after copying but completion accepted")
	}
}
