//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

func seedAccount(t *testing.T, s *postgres.Store, administrator bool) (string, string) {
	t.Helper()
	ctx := context.Background()
	id := uuid.NewString()
	handle := "admin_" + id[:8]
	if _, err := s.Pool.Exec(
		ctx,
		`INSERT INTO app.users(id,email_normalized,handle,display_name,state,provisioned_at) VALUES($1,$2,$3,'Fixture','ACTIVE',now())`,
		id,
		handle+"@example.test",
		handle,
	); err != nil {
		t.Fatal(err)
	}
	if administrator {
		if _, err := s.Pool.Exec(
			ctx,
			`INSERT INTO app.account_administrators(user_id,principal) VALUES($1,'test')`,
			id,
		); err != nil {
			t.Fatal(err)
		}
	}
	session, err := s.CreateSession(ctx, id, 1, security.Hash(uuid.NewString()), "fixture-v1")
	if err != nil {
		t.Fatal(err)
	}
	return id, session.ID
}

func quotaCommand(actor, session, target string) wire.Command {
	hash := sha256.Sum256([]byte("synthetic quota command"))
	return wire.Command{
		ActorID:         actor,
		SessionID:       session,
		AuthVersion:     1,
		RouteScope:      "PUT /api/v1/admin/users/" + target + "/quota",
		IdempotencyKey:  uuid.NewString(),
		RequestHash:     hash[:],
		Action:          "quota.override",
		TargetID:        target,
		ExpectedVersion: 1,
		Change:          wire.Change{Reason: "Synthetic migration verification", LimitBytes: 2 << 30},
	}
}

func TestAdminAdmissionReceiptAndRetry(t *testing.T) {
	store, _ := fixtureStore(t)
	ctx := context.Background()
	actor, session := seedAccount(t, store, true)
	target, _ := seedAccount(t, store, false)
	command := quotaCommand(actor, session, target)
	admitted, err := store.AdmitAdmin(ctx, command)
	if err != nil || admitted.State != "ACCEPTED" {
		t.Fatal("admission", err)
	}
	again, err := store.AdmitAdmin(ctx, command)
	if err != nil || again.ID != admitted.ID {
		t.Fatal("admission retry created new command", err)
	}
	changed := command
	changed.Change.LimitBytes++
	if _, err := store.AdmitAdmin(ctx, changed); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("changed binding accepted", err)
	}
	var count int
	if err := store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.account_admin_audit`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("audit finalized before media receipt")
	}
	previous, next := int64(1<<30), int64(2<<30)
	receipt := wire.Receipt{
		CommandID:          admitted.ID,
		BindingHash:        admitted.BindingHash,
		PreviousLimitBytes: &previous,
		LimitBytes:         &next,
	}
	// Already admitted work remains authorized after subsequent role revocation.
	if _, err := store.Pool.Exec(
		ctx,
		`DELETE FROM app.account_administrators WHERE user_id=$1`,
		actor,
	); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.AdminReceipt(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.account_admin_audit`).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("duplicate audit receipt")
	}
	wrong := receipt
	different := next + 1
	wrong.LimitBytes = &different
	if err := store.AdminReceipt(ctx, wrong); fault.Code(err) != "idempotency_conflict" {
		t.Fatal("receipt overwrite accepted", err)
	}
	if _, err := store.AdmitAdmin(ctx, command); fault.Code(err) != "operation_not_allowed" {
		t.Fatal("revoked administrator replay accepted", err)
	}
	final, err := store.AdminAdmission(ctx, admitted.ID)
	if err != nil || final.State != "SUCCEEDED" {
		t.Fatal("admitted work lost outcome", err)
	}
}

func TestRevocationFencesWaitingAdmission(t *testing.T) {
	store, _ := fixtureStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	actor, session := seedAccount(t, store, true)
	target, _ := seedAccount(t, store, false)
	tx, err := store.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT id FROM app.users WHERE id=$1 FOR UPDATE`, actor); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM app.account_administrators WHERE user_id=$1`, actor); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := store.AdmitAdmin(ctx, quotaCommand(actor, session, target)); done <- err }()
	waiting := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := store.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE '%app.users%')`).
			Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !waiting {
		t.Fatal("admission never waited on actor lock")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; fault.Code(err) != "operation_not_allowed" {
		t.Fatal("role revocation bypassed", err)
	}
	var count int
	if err := store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.admin_commands`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("revoked administrator command persisted")
	}
}
