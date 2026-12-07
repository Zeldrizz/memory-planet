//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRecoveryPinsFenceGCAndLateAcquisition(t *testing.T) {
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "media")
	if err := migrations.Apply(ctx, cfg.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	pool, err := database.Open(ctx, cfg.RuntimeDSN, "recovery-pin-test", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := &postgres.Store{Pool: pool, Epoch: cfg.RecoveryEpoch}
	account := owner(t, s)
	operator, err := pgx.Connect(ctx, cfg.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer operator.Close(ctx)
	if _, err = operator.Exec(ctx, "SET ROLE mp_media_owner"); err != nil {
		t.Fatal(err)
	}
	blob, action := uuid.NewString(), uuid.NewString()
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("synthetic immutable bytes")))
	_, err = pool.Exec(
		ctx,
		`INSERT INTO app.blob_objects(id,owner_id,purpose,object_key,state,expected_bytes,actual_bytes,sha256,recovery_epoch,retirement_id)
        VALUES($1::uuid,$2,'ORIGINAL',$1::text,'RETIRED',25,25,$3,$4,$5)`,
		blob,
		account.ID,
		hash,
		cfg.RecoveryEpoch,
		action,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO app.attachment_actions(id,action,action_hash,owner_id,asset_id,state)
        VALUES($1,'{"kind":"DETACH"}',decode($2,'hex'),$3,$4,'COMPLETE')`, action, hash, account.ID, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	f := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err = recovery.Change(ctx, operator, f, true); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err = operator.Exec(
			ctx,
			"SELECT runtime.acquire_recovery_pins($1,$2)",
			f.SetID,
			f.Epoch,
		); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = recovery.Change(ctx, operator, f, false); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimBlobDelete(ctx, account.ID, blob); fault.Code(err) != "state_conflict" {
		t.Fatal("GC claimed pinned object", err)
	}
	if _, err = pool.Exec(ctx, "DELETE FROM runtime.recovery_pin_objects"); err == nil {
		t.Fatal("runtime removed operator pins")
	}
	if _, err = pool.Exec(ctx, "SELECT runtime.release_recovery_pins($1,$2)", f.SetID, f.Epoch); err == nil {
		t.Fatal("runtime called operator close")
	}
	if _, err = operator.Exec(
		ctx,
		"SELECT runtime.release_recovery_pins($1,$2)",
		f.SetID,
		f.Epoch+1,
	); err == nil {
		t.Fatal("wrong epoch closed pins")
	}
	if _, err = s.ClaimBlobDelete(ctx, account.ID, blob); fault.Code(err) != "state_conflict" {
		t.Fatal("wrong epoch removed pin", err)
	}
	for range 2 {
		if _, err = operator.Exec(
			ctx,
			"SELECT runtime.release_recovery_pins($1,$2)",
			f.SetID,
			f.Epoch,
		); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = operator.Exec(
		ctx,
		"SELECT runtime.acquire_recovery_pins($1,$2)",
		f.SetID,
		f.Epoch,
	); err == nil {
		t.Fatal("late acquisition resurrected pins")
	}
	if _, err = s.ClaimBlobDelete(ctx, account.ID, blob); err != nil {
		t.Fatal("released pin blocked eligible GC", err)
	}
	next := recovery.Fence{SetID: uuid.NewString(), Epoch: 2}
	if _, err = recovery.Change(ctx, operator, next, true); err != nil {
		t.Fatal(err)
	}
	if _, err = operator.Exec(
		ctx,
		"SELECT runtime.release_recovery_pins($1,$2)",
		next.SetID,
		next.Epoch,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = operator.Exec(
		ctx,
		"SELECT runtime.acquire_recovery_pins($1,$2)",
		next.SetID,
		next.Epoch,
	); err == nil {
		t.Fatal("close-before-acquire lost")
	}
}
