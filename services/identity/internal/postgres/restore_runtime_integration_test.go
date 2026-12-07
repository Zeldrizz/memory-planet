//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	admin "memoryplanet/contracts/administration"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreIdentityRuntimeRearmsAdmissionsWithoutOldLeases(t *testing.T) {
	ctx := context.Background()
	db := testkit.OwnedDatabase(t, "identity")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	conn, target := testkit.ClosedRestore(t, db, "identity")
	active, removed, quota, unknown := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	event := testkit.PrivacyEvent(
		t,
		removed,
		"identity",
		"ACCOUNT_DELETE",
		map[string]string{"owner_id": removed},
	)
	var envelope privacy.Envelope
	if err := json.Unmarshal(event.RawEnvelope, &envelope); err != nil {
		t.Fatal(err)
	}
	command := admin.Command{
		ActorID:         active,
		SessionID:       uuid.NewString(),
		AuthVersion:     1,
		RouteScope:      "PUT /api/v1/admin/storage-policy",
		IdempotencyKey:  "recovery",
		RequestHash:     make([]byte, 32),
		Action:          "quota.default",
		ExpectedVersion: 1,
		Change:          admin.Change{Reason: "Recovery fixture", LimitBytes: 1024},
	}
	parameters, _ := json.Marshal(command)
	binding := sha256.Sum256(parameters)
	run := func(fn func(pgx.Tx) error) error { return recovery.InRestoreTx(ctx, conn, target, fn) }
	if err := run(func(tx pgx.Tx) error {
		for _, id := range []string{active, removed} {
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.users(id,email_normalized,handle,display_name,state,generation)
 VALUES($1,$1::uuid::text||'@example.test','u_'||left($1::uuid::text,8),'Fixture',CASE WHEN $1=$2::uuid THEN 'DELETING' ELSE 'ACTIVE' END,CASE WHEN $1=$2::uuid THEN 2 ELSE 1 END)`,
				id,
				removed,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.account_provisioning(owner_id,generation,memories_done,media_done,lease_token,lease_until,attempts)
 SELECT id,generation,true,true,gen_random_uuid(),now()+interval '1 hour',3 FROM app.users WHERE id=$1`,
				id,
			); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,envelope,envelope_hash)
 VALUES($1,$2,'ACCOUNT_DELETE',$3,$4,$5,$6)`,
			event.Intent.ID,
			removed,
			event.Intent.Targets,
			envelope.Digest,
			[]byte(event.RawEnvelope),
			event.Receipt.Reference,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.account_deletions(id,owner_id,generation,recovery_epoch,lease_token,lease_until)
 VALUES($1,$2,2,$3,gen_random_uuid(),now()+interval '1 hour')`,
			event.Intent.ID,
			removed,
			db.RecoveryEpoch,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.account_deletion_participants(workflow_id,participant,fenced,complete,acknowledged_at)
 SELECT $1,unnest(ARRAY['memories','media','archives','discovery']),true,true,now()`,
			event.Intent.ID,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(
			ctx,
			`INSERT INTO app.admin_commands(id,actor_id,session_id,route_scope,key_hash,request_hash,binding_hash,action,expected_version,parameters)
 VALUES($1,$2,$3,$4,$5,$5,$6,'quota.default',1,$7)`,
			quota,
			active,
			command.SessionID,
			command.RouteScope,
			make([]byte, 32),
			binding[:],
			parameters,
		); err != nil {
			return err
		}
		for _, job := range []struct{ kind, aggregate, owner string }{{"MAIL", uuid.NewString(), active}, {"PRIVACY_JOURNAL", event.Intent.ID, removed}, {"ADMIN_QUOTA", quota, active}} {
			var id string
			if err := tx.QueryRow(ctx, `INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count,lease_token,lease_until,sensitive_payload_encrypted,sensitive_payload_key_id)
 VALUES($1,$2,'fixture',$3,'old:'||$3::uuid::text,'RUNNING',1,gen_random_uuid(),now()+interval '1 hour','sensitive','old-key') RETURNING id::text`, job.owner, job.kind, job.aggregate).
				Scan(&id); err != nil {
				return err
			}
			if _, err := tx.Exec(
				ctx,
				`INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role) SELECT id,1,lease_token,'old' FROM app.jobs WHERE id=$1`,
				id,
			); err != nil {
				return err
			}
		}
		_, err := tx.Exec(
			ctx,
			`INSERT INTO app.jobs(id,kind,aggregate_type,aggregate_id,dedupe_key) VALUES($1,'FUTURE_UNKNOWN','fixture',$1,'unknown')`,
			unknown,
		)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	journal := testkit.PrivacyManifest(t, event)
	if err := recovery.StartReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, journal); err == nil {
		t.Fatal("pending privacy accepted before delivery and replay")
	}
	if err := recovery.ReplayEvent(ctx, conn, target, event, postgres.ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, journal); err != nil {
		t.Fatal(err)
	}
	reconcile := func(tx pgx.Tx) error {
		result, err := postgres.ReconcileRestoreRuntime(ctx, tx)
		if err == nil &&
			(!result.Reconciled || result.ApplicationOpened || result.Stamp.Epoch != target.Epoch) {
			t.Fatal("invalid runtime acknowledgment")
		}
		return err
	}
	if err := run(reconcile); err == nil {
		t.Fatal("unknown pending work discarded")
	}
	if err := run(
		func(tx pgx.Tx) error { _, err := tx.Exec(ctx, `DELETE FROM app.jobs WHERE id=$1`, unknown); return err },
	); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := run(reconcile); err != nil {
			t.Fatal(err)
		}
	}
	var ok bool
	assertions := []struct {
		sql  string
		args []any
	}{
		{
			`SELECT count(*)=3 AND bool_and(state='CANCELLED' AND lease_token IS NULL AND lease_until IS NULL AND sensitive_payload_encrypted IS NULL AND sensitive_payload_key_id IS NULL) FROM app.jobs WHERE dedupe_key LIKE 'old:%'`,
			nil,
		},
		{
			`SELECT count(*)=1 AND bool_and(state='PENDING' AND kind='ADMIN_QUOTA' AND lease_token IS NULL AND attempt_count=0) FROM app.jobs WHERE dedupe_key LIKE 'restore:%'`,
			nil,
		},
		{
			`SELECT count(*)=3 AND bool_and(finished_at IS NOT NULL AND outcome='CANCELLED') FROM app.job_attempts`,
			nil,
		},
		{
			`SELECT state='ACCEPTED' AND binding_hash=$2 AND parameters=$3::jsonb FROM app.admin_commands WHERE id=$1`,
			[]any{quota, binding[:], parameters},
		},
		{
			`SELECT state='PENDING' AND NOT memories_done AND NOT media_done AND lease_token IS NULL AND attempts=0 FROM app.account_provisioning WHERE owner_id=$1`,
			[]any{active},
		},
		{
			`SELECT state='CANCELLED' AND lease_token IS NULL FROM app.account_provisioning WHERE owner_id=$1`,
			[]any{removed},
		},
		{
			`SELECT state='PENDING' AND generation=2 AND recovery_epoch=$2 AND lease_token IS NULL FROM app.account_deletions WHERE id=$1`,
			[]any{event.Intent.ID, target.Epoch},
		},
		{
			`SELECT count(*)=4 AND bool_and(NOT complete AND NOT fenced AND acknowledged_at IS NULL) FROM app.account_deletion_participants WHERE workflow_id=$1`,
			[]any{event.Intent.ID},
		},
		{
			`SELECT restore_required AND recovery_epoch=$1 FROM app.runtime_control WHERE singleton`,
			[]any{target.Epoch},
		},
	}
	for i, a := range assertions {
		if err := conn.QueryRow(ctx, a.sql, a.args...).Scan(&ok); err != nil || !ok {
			t.Fatal("runtime invariant", i, err)
		}
	}
	if err := recovery.Ready(ctx, conn); err == nil {
		t.Fatal("runtime reconciliation opened traffic")
	}
	// Mutate only disposable rows, roll back every fault, and require repeat
	// reconciliation to reject it instead of returning its old success receipt.
	for _, statement := range []string{
		`UPDATE app.jobs SET state='PENDING' WHERE kind='MAIL'`,
		`UPDATE app.jobs SET state='CANCELLED' WHERE dedupe_key LIKE 'restore:%'`,
		`UPDATE app.jobs SET aggregate_type='unexpected' WHERE dedupe_key LIKE 'restore:%'`,
		`UPDATE app.jobs SET lease_token=gen_random_uuid(),lease_until=now()+interval '1 hour' WHERE dedupe_key LIKE 'restore:%'`,
		`UPDATE app.runtime_control SET restore_required=false WHERE singleton`,
		`UPDATE app.account_provisioning SET lease_token=gen_random_uuid(),lease_until=now()+interval '1 hour' WHERE state='PENDING'`,
		`UPDATE app.account_deletions SET recovery_epoch=gen_random_uuid() WHERE state='PENDING'`,
	} {
		faultChecked := false
		rollback := errors.New("synthetic rollback")
		err := run(func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return err
			}
			if err := reconcile(tx); err == nil {
				t.Error("changed runtime hidden by prior receipt", statement)
			}
			faultChecked = true
			return rollback
		})
		if !errors.Is(err, rollback) || !faultChecked {
			t.Fatal("fault setup failed", err)
		}
	}
	for _, statement := range []string{
		`INSERT INTO app.sessions(user_id,token_hash,csrf_key_id,auth_version,idle_expires_at,absolute_expires_at)
   VALUES($1,decode(repeat('aa',32),'hex'),'fixture',1,now()+interval '1 hour',now()+interval '1 hour')`,
		`INSERT INTO app.email_tokens(user_id,purpose,token_hash,email_snapshot,auth_version_at_issue,expires_at)
   VALUES($1,'RESET_PASSWORD',decode(repeat('aa',32),'hex'),'fixture@example.test',1,now()+interval '1 hour')`,
	} {
		rollback := errors.New("synthetic credentials rollback")
		if err := run(func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, statement, active); err != nil {
				return err
			}
			if err := reconcile(tx); err == nil {
				t.Error("resurrected credential accepted")
			}
			return rollback
		}); !errors.Is(err, rollback) {
			t.Fatal(err)
		}
	}
	if err := run(reconcile); err != nil {
		t.Fatal("valid repeated recovery rejected", err)
	}
	// A new journal invalidates an old one-time runtime acknowledgment as well.
	laterOwner := uuid.NewString()
	later := testkit.PrivacyEvent(
		t,
		laterOwner,
		"identity",
		"ACCOUNT_DELETE",
		map[string]string{"owner_id": laterOwner},
	)
	changed := testkit.PrivacyManifest(t, event, later)
	if err := recovery.StartReplay(ctx, conn, target, changed); err != nil {
		t.Fatal(err)
	}
	if err := recovery.ReplayEvent(ctx, conn, target, later, postgres.ReplayRestriction); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, changed); err != nil {
		t.Fatal(err)
	}
	if err := run(reconcile); err == nil {
		t.Fatal("changed journal reused old runtime proof")
	}
}
