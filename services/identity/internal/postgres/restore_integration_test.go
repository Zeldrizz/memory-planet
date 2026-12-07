//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreDeletesNewerAccountAndRevokesOlderCredentials(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "identity")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "identity")
	owner, other := uuid.NewString(), uuid.NewString()
	err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		for _, id := range []string{owner, other} {
			if _, err := tx.Exec(ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state)
    VALUES($1,$2,$3,'Fixture','ACTIVE')`, id, id+"@example.test", "u_"+id[:8]); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.sessions(user_id,token_hash,csrf_key_id,auth_version,idle_expires_at,absolute_expires_at)
    VALUES($1,sha256($1::uuid::text::bytea),'test',1,now()+interval '1 day',now()+interval '1 day')`,
				id,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.email_tokens(user_id,purpose,token_hash,email_snapshot,auth_version_at_issue,expires_at)
    VALUES($1,'RESET_PASSWORD',sha256($1::uuid::text::bytea),$2,1,now()+interval '1 day')`,
				id,
				id+"@example.test",
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	event := testkit.PrivacyEvent(
		t,
		owner,
		"identity",
		"ACCOUNT_DELETE",
		map[string]string{"owner_id": owner},
	)
	manifest := testkit.PrivacyManifest(t, event)
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction); err != nil {
			t.Fatal(err)
		}
	}
	if err := recovery.InRestoreTx(
		ctx,
		conn,
		target,
		func(tx pgx.Tx) error { return postgres.ReconcileRestoreCredentials(ctx, tx) },
	); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	var epochBound bool
	if err := conn.QueryRow(ctx, `SELECT restore_required AND recovery_epoch=$1 FROM app.runtime_control WHERE singleton`, target.Epoch).
		Scan(&epochBound); err != nil ||
		!epochBound {
		t.Fatal("restored identity epoch not closed", err)
	}
	var deleted, otherActive bool
	var credentials, participants int
	if err := conn.QueryRow(ctx, `SELECT state='DELETING' AND generation=2 AND auth_version=2 FROM app.users WHERE id=$1`, owner).
		Scan(&deleted); err != nil ||
		!deleted {
		t.Fatal(deleted, err)
	}
	if err := conn.QueryRow(ctx, `SELECT state='ACTIVE' FROM app.users WHERE id=$1`, other).
		Scan(&otherActive); err != nil ||
		!otherActive {
		t.Fatal(otherActive, err)
	}
	if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.sessions WHERE revoked_at IS NULL)+
  (SELECT count(*) FROM app.email_tokens WHERE invalidated_at IS NULL)`).Scan(&credentials); err != nil || credentials != 0 {
		t.Fatal(credentials, err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM app.account_deletion_participants WHERE workflow_id=$1`, event.Intent.ID).
		Scan(&participants); err != nil ||
		participants != 4 {
		t.Fatal(participants, err)
	}
	if err := recovery.Ready(ctx, conn); err == nil {
		t.Fatal("opened after replay")
	}
}
