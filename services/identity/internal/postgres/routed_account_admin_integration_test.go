//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func accountAdminOwner(t *testing.T, f registrationFixture, node int, administrator bool) (string, identity.Session) {
	t.Helper()
	id := accountAdminOwnerID(t, f, node)
	handle := "admin_" + id[:8]
	if _, err := f.admins[node].Exec(f.ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state,provisioned_at)
        VALUES($1,$2,$3,'Administrative fixture','ACTIVE',now())`, id, handle+"@example.test", handle); err != nil {
		t.Fatal(err)
	}
	if administrator {
		if _, err := f.admins[node].Exec(f.ctx, `INSERT INTO app.account_administrators(user_id,principal) VALUES($1,'fixture')`, id); err != nil {
			t.Fatal(err)
		}
	}
	session, err := f.repo.CreateSession(f.ctx, id, 1, security.Hash(uuid.NewString()), "fixture-v1")
	if err != nil {
		t.Fatal(err)
	}
	return id, session
}

func accountAdminOwnerID(t *testing.T, f registrationFixture, node int) string {
	t.Helper()
	for {
		id := uuid.NewString()
		bucket, err := shards.OwnerBucket(id)
		if err != nil {
			t.Fatal(err)
		}
		if f.node(bucket) == node {
			return id
		}
	}
}

func accountAdminCommand(actor string, session identity.Session, target string, version int64) wire.Command {
	command := quotaCommand(actor, session.ID, target)
	command.Action = "account.block"
	command.RouteScope = "PUT /api/v1/admin/users/" + target + "/block"
	command.ExpectedVersion = version
	command.Change = wire.Change{Blocked: true, Reason: "Controlled administrative fixture"}
	return command
}

func nativeAdminAdmissionID(t *testing.T, f registrationFixture, node int, command wire.Command) string {
	t.Helper()
	hash := sha256.Sum256([]byte(command.IdempotencyKey))
	var id string
	if err := f.admins[node].QueryRow(f.ctx, `SELECT id::text FROM app.admin_commands WHERE actor_id=$1 AND route_scope=$2 AND key_hash=$3`, command.ActorID, command.RouteScope, hash[:]).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func requireNativeAdminFailure(t *testing.T, admission wire.Admission, err error, code string) {
	t.Helper()
	var result struct {
		Code string `json:"code"`
	}
	if err != nil || admission.State != "FAILED" || json.Unmarshal(admission.Result, &result) != nil || result.Code != code {
		t.Fatalf("unexpected durable failure: state=%s code=%s error=%v", admission.State, result.Code, err)
	}
}

func TestRoutedAccountAdministration(t *testing.T) {
	f := registrationDatabaseFor(t, "mp_identity_admin")
	actor, session := accountAdminOwner(t, f, 0, true)
	t.Run("cross-primary success and exact replay", func(t *testing.T) {
		target, targetSession := accountAdminOwner(t, f, 1, false)
		if _, err := f.admins[1].Exec(f.ctx, `INSERT INTO app.email_tokens(user_id,purpose,token_hash,email_snapshot,auth_version_at_issue,expires_at)
            VALUES($1,'RESET_PASSWORD',$2,'fixture@example.test',1,now()+interval '1 hour')`, target, security.Hash(uuid.NewString())); err != nil {
			t.Fatal(err)
		}
		command := accountAdminCommand(actor, session, target, 1)
		first, err := f.repo.AdmitAdmin(f.ctx, command)
		if err != nil || first.State != "SUCCEEDED" {
			t.Fatal("cross-primary administration failed", err)
		}
		for range 2 {
			again, err := f.repo.AdmitAdmin(f.ctx, command)
			if err != nil || again.ID != first.ID || again.State != "SUCCEEDED" {
				t.Fatal("retry changed accepted command", err)
			}
		}
		status, err := f.repo.AccountStatus(f.ctx, target)
		if err != nil || !status.Blocked || status.Version != 2 || status.AuthVersion != 2 {
			t.Fatal("effect repeated or absent", status, err)
		}
		var sessionRevoked, tokensRevoked, receipt, audit, noForeign bool
		if err := f.admins[1].QueryRow(f.ctx, `SELECT
            EXISTS(SELECT 1 FROM app.sessions WHERE id=$1 AND revoked_at IS NOT NULL),
            NOT EXISTS(SELECT 1 FROM app.email_tokens WHERE user_id=$2 AND invalidated_at IS NULL),
            (SELECT count(*)=1 FROM app.admin_target_receipts WHERE id=$3 AND actor_id=$4 AND target_id=$2)`, targetSession.ID, target, first.ID, actor).Scan(&sessionRevoked, &tokensRevoked, &receipt); err != nil {
			t.Fatal(err)
		}
		if err := f.admins[0].QueryRow(f.ctx, `SELECT
            (SELECT count(*)=1 FROM app.account_admin_audit WHERE actor_id=$1 AND target_id=$2),
            NOT EXISTS(SELECT 1 FROM app.users WHERE id=$2)`, actor, target).Scan(&audit, &noForeign); err != nil {
			t.Fatal(err)
		}
		if !sessionRevoked || !tokensRevoked || !receipt || !audit || !noForeign {
			t.Fatal("cross-primary result or isolation lost")
		}
		if _, err := f.locals[0].Pool.Exec(f.ctx, `UPDATE app.admin_commands SET target_id=$2 WHERE id=$1`, first.ID, actor); err == nil {
			t.Fatal("runtime reassigned accepted command")
		}
		if _, err := f.locals[1].Pool.Exec(f.ctx, `UPDATE app.admin_target_receipts SET actor_id=$2 WHERE id=$1`, first.ID, target); err == nil {
			t.Fatal("runtime rewrote target receipt")
		}
	})
	t.Run("same-primary distinct owners release root transactions", func(t *testing.T) {
		target, _ := accountAdminOwner(t, f, 0, false)
		out, err := f.repo.AdmitAdmin(f.ctx, accountAdminCommand(actor, session, target, 1))
		if err != nil || out.State != "SUCCEEDED" {
			t.Fatal("one-connection router retained an earlier owner transaction", err)
		}
	})
	t.Run("stable conflicts and protected targets", func(t *testing.T) {
		target, _ := accountAdminOwner(t, f, 1, false)
		command := accountAdminCommand(actor, session, target, 2)
		out, err := f.repo.AdmitAdmin(f.ctx, command)
		requireNativeAdminFailure(t, out, err, "version_conflict")
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE app.users SET version=2 WHERE id=$1`, target); err != nil {
			t.Fatal(err)
		}
		again, err := f.repo.AdmitAdmin(f.ctx, command)
		requireNativeAdminFailure(t, again, err, "version_conflict")
		if again.ID != out.ID {
			t.Fatal("failed outcome replaced")
		}
		status, err := f.repo.AccountStatus(f.ctx, target)
		if err != nil || status.Blocked || status.Version != 2 {
			t.Fatal("terminal failure later changed target", err)
		}
		protected, _ := accountAdminOwner(t, f, 1, true)
		out, err = f.repo.AdmitAdmin(f.ctx, accountAdminCommand(actor, session, protected, 1))
		requireNativeAdminFailure(t, out, err, "operation_not_allowed")
		out, err = f.repo.AdmitAdmin(f.ctx, accountAdminCommand(actor, session, actor, 1))
		requireNativeAdminFailure(t, out, err, "operation_not_allowed")
		missing := accountAdminOwnerID(t, f, 1)
		out, err = f.repo.AdmitAdmin(f.ctx, accountAdminCommand(actor, session, missing, 1))
		requireNativeAdminFailure(t, out, err, "resource_not_found")
	})
	t.Run("target commit survives failed author acknowledgement", func(t *testing.T) {
		target, _ := accountAdminOwner(t, f, 1, false)
		command := accountAdminCommand(actor, session, target, 1)
		if _, err := f.admins[0].Exec(f.ctx, `CREATE FUNCTION app.fixture_fail_admin_ack() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'fixture acknowledgement unavailable' USING ERRCODE='XX000'; END; $$;
            CREATE TRIGGER fixture_fail_admin_ack AFTER UPDATE ON app.admin_commands
            FOR EACH ROW EXECUTE FUNCTION app.fixture_fail_admin_ack()`); err != nil {
			t.Fatal(err)
		}
		drop := func() {
			_, _ = f.admins[0].Exec(context.Background(), `DROP TRIGGER IF EXISTS fixture_fail_admin_ack ON app.admin_commands;DROP FUNCTION IF EXISTS app.fixture_fail_admin_ack()`)
		}
		t.Cleanup(drop)
		if out, err := f.repo.AdmitAdmin(f.ctx, command); err == nil || out.ID != "" {
			t.Fatal("unconfirmed author result escaped", err)
		}
		id := nativeAdminAdmissionID(t, f, 0, command)
		status, err := f.repo.AccountStatus(f.ctx, target)
		if err != nil || !status.Blocked || status.Version != 2 {
			t.Fatal("target effect was not committed before acknowledgement", err)
		}
		drop()
		_, router := identityRouter(t, testkit.SQLShards(t, "mp_identity_admin"))
		replacement, err := postgres.NewRoutedRepository(router, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := replacement.ExecuteAccountAdmin(f.ctx, actor, id); err != nil {
				t.Fatal(err)
			}
		}
		status, err = replacement.AccountStatus(f.ctx, target)
		if err != nil || status.Version != 2 {
			t.Fatal("lost acknowledgement repeated target mutation", err)
		}
		out, err := replacement.AdminAdmissionFor(f.ctx, actor, id)
		if err != nil || out.State != "SUCCEEDED" {
			t.Fatal("new worker did not resume durable receipt", err)
		}
		var count int
		if err := f.admins[0].QueryRow(f.ctx, `SELECT count(*) FROM app.account_admin_audit WHERE actor_id=$1 AND target_id=$2`, actor, target).Scan(&count); err != nil || count != 1 {
			t.Fatal("audit repeated after acknowledgement retry", count, err)
		}
	})
	t.Run("accepted work survives author revocation and target fence", func(t *testing.T) {
		other, otherSession := accountAdminOwner(t, f, 0, true)
		target, _ := accountAdminOwner(t, f, 1, false)
		bucket, _ := shards.OwnerBucket(target)
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		command := accountAdminCommand(other, otherSession, target, 1)
		if out, err := f.repo.AdmitAdmin(f.ctx, command); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
			t.Fatal("fenced target was used", err)
		}
		id := nativeAdminAdmissionID(t, f, 0, command)
		if _, err := f.admins[0].Exec(f.ctx, `DELETE FROM app.account_administrators WHERE user_id=$1;`, other); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[0].Exec(f.ctx, `UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1`, other); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		if err := f.repo.ExecuteAccountAdmin(f.ctx, other, id); err != nil {
			t.Fatal("durable admission lost with its session", err)
		}
		out, err := f.repo.AdminAdmissionFor(f.ctx, other, id)
		if err != nil || out.State != "SUCCEEDED" {
			t.Fatal("accepted work did not finish", err)
		}
		command.IdempotencyKey = uuid.NewString()
		if out, err := f.repo.AdmitAdmin(f.ctx, command); fault.Code(err) != "operation_not_allowed" || out.ID != "" {
			t.Fatal("revoked actor admitted new work", err)
		}
	})
	t.Run("quota admission accepts a target on another primary", func(t *testing.T) {
		target, _ := accountAdminOwner(t, f, 1, false)
		command := quotaCommand(actor, session.ID, target)
		out, err := f.repo.AdmitAdmin(f.ctx, command)
		if err != nil || out.State != "ACCEPTED" || out.Command.TargetID != target {
			t.Fatal("quota admission retained a local target foreign key", err)
		}
	})
	t.Run("prepare account command entirely on healthy primary", func(t *testing.T) {
		actor, session := accountAdminOwner(t, f, 1, true)
		target, _ := accountAdminOwner(t, f, 1, false)
		command := accountAdminCommand(actor, session, target, 1)
		raw, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "identity-admin-healthy.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
	})
	t.Log("Real two-primary account administration: exact target mutation, local/remote root boundaries, immutable results, role/session protection and durable acknowledgement replay")
}

func TestAccountAdministrationWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_admin")
	_, router := identityRouter(t, fixture)
	repo, err := postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "identity-admin-healthy.json"))
	if err != nil {
		t.Fatal(err)
	}
	var command wire.Command
	if err := json.Unmarshal(raw, &command); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := time.Now()
	out, err := repo.AdmitAdmin(ctx, command)
	if err != nil || out.State != "SUCCEEDED" {
		t.Fatal("healthy owner administration depends on paused primary", err)
	}
	status, err := repo.AccountStatus(ctx, command.TargetID)
	if err != nil || !status.Blocked || status.Version != 2 {
		t.Fatal("healthy target effect absent or repeated", err)
	}
	t.Logf("Healthy B author and target completed administrative command in %s with A physically paused", time.Since(started))
}
