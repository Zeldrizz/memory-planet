//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func roleCommand(t *testing.T, f registrationFixture, coordinator int, target string) wire.RoleCommand {
	t.Helper()
	return wire.RoleCommand{ExpectedVersion: 1, CommandID: accountAdminOwnerID(t, f, coordinator), OwnerID: target, Action: "grant-admin", Reason: "Operator role fixture"}
}
func requireOperatorState(t *testing.T, f registrationFixture, node int, c wire.RoleCommand, version int64, admin bool) {
	t.Helper()
	var valid bool
	if err := f.admins[node].QueryRow(f.ctx, `SELECT version=$2 AND auth_version=$2
        AND EXISTS(SELECT 1 FROM app.account_administrators WHERE user_id=$1)=$3
        AND NOT EXISTS(SELECT 1 FROM app.sessions WHERE user_id=$1 AND revoked_at IS NULL)
        FROM app.users WHERE id=$1`, c.OwnerID, version, admin).Scan(&valid); err != nil || !valid {
		t.Fatal("operator effect was lost/repeated", valid, err)
	}
}

func TestRoutedOperatorRoles(t *testing.T) {
	f := registrationDatabaseFor(t, "mp_identity_operator")
	target, _ := accountAdminOwner(t, f, 1, false)
	command := roleCommand(t, f, 0, target)
	t.Run("remote coordinator exact replay", func(t *testing.T) {
		for range 3 {
			out, err := f.repo.OperatorRole(f.ctx, command)
			if err != nil || out.UserID != target || !out.IsAdmin {
				t.Fatal(out, err)
			}
		}
		requireOperatorState(t, f, 1, command, 2, true)
		var valid bool
		if err := f.admins[1].QueryRow(f.ctx, `SELECT
            (SELECT count(*)=1 FROM app.operator_role_receipts WHERE id=$1)
            AND (SELECT count(*)=1 FROM app.audit_events WHERE safe_details->>'command_id'=$1::text)
            AND (SELECT count(*)=1 FROM runtime.outbox WHERE owner_id=$2)`, command.CommandID, target).Scan(&valid); err != nil || !valid {
			t.Fatal("duplicate target receipts/audit/outbox", valid, err)
		}
	})
	t.Run("one global ID cannot change target action or reason", func(t *testing.T) {
		other, _ := accountAdminOwner(t, f, 0, false)
		for _, changed := range []wire.RoleCommand{
			{ExpectedVersion: 1, CommandID: command.CommandID, OwnerID: other, Action: command.Action, Reason: command.Reason},
			{ExpectedVersion: 1, CommandID: command.CommandID, OwnerID: target, Action: "revoke-admin", Reason: command.Reason},
			{ExpectedVersion: 1, CommandID: command.CommandID, OwnerID: target, Action: command.Action, Reason: "Changed reason"},
			{ExpectedVersion: 2, CommandID: command.CommandID, OwnerID: target, Action: command.Action, Reason: command.Reason},
		} {
			out, err := f.repo.OperatorRole(f.ctx, changed)
			if fault.Code(err) != "idempotency_conflict" || out.UserID != "" {
				t.Fatal("global binding changed", out, err)
			}
		}
		requireOperatorState(t, f, 1, command, 2, true)
		status, err := f.repo.Profile(f.ctx, other)
		if err != nil || status.IsAdmin || status.AuthVersion != 1 {
			t.Fatal("conflicting other owner mutated", err)
		}
	})
	t.Run("same primary separate roots revoke", func(t *testing.T) {
		revoke := roleCommand(t, f, 1, target)
		revoke.Action = "revoke-admin"
		revoke.ExpectedVersion = 2
		if out, err := f.repo.OperatorRole(f.ctx, revoke); err != nil || out.IsAdmin {
			t.Fatal(out, err)
		}
		requireOperatorState(t, f, 1, revoke, 3, false)
	})
	t.Run("missing target durable negative", func(t *testing.T) {
		missing := accountAdminOwnerID(t, f, 1)
		c := roleCommand(t, f, 0, missing)
		out, err := f.repo.OperatorRole(f.ctx, c)
		if fault.Code(err) != "resource_not_found" || out.UserID != "" {
			t.Fatal("missing target", out, err)
		}
		if _, err := f.admins[1].Exec(f.ctx, `INSERT INTO app.users(id,email_normalized,handle,display_name,state)
            VALUES($1,'late_operator@example.test','late_operator','Late target','ACTIVE')`, missing); err != nil {
			t.Fatal(err)
		}
		if _, err := f.repo.OperatorRole(f.ctx, c); fault.Code(err) != "resource_not_found" {
			t.Fatal("negative replay changed with new target", err)
		}
		status, err := f.repo.Profile(f.ctx, missing)
		if err != nil || status.IsAdmin || status.Version != 1 {
			t.Fatal("late target was mutated", err)
		}
	})
	t.Run("target receipt failure rolls back role", func(t *testing.T) {
		owner, _ := accountAdminOwner(t, f, 1, false)
		c := roleCommand(t, f, 0, owner)
		if _, err := f.admins[1].Exec(f.ctx, `CREATE FUNCTION app.fixture_fail_role_receipt() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture receipt failure' USING ERRCODE='40001';END;$$;
            CREATE TRIGGER fixture_fail_role_receipt BEFORE INSERT ON app.operator_role_receipts FOR EACH ROW EXECUTE FUNCTION app.fixture_fail_role_receipt()`); err != nil {
			t.Fatal(err)
		}
		out, err := f.repo.OperatorRole(f.ctx, c)
		if fault.Code(err) != "dependency_unavailable" || out.UserID != "" {
			t.Fatal("target commit error leaked result", out, err)
		}
		status, err := f.repo.Profile(f.ctx, owner)
		if err != nil || status.IsAdmin || status.Version != 1 {
			t.Fatal("effect escaped receipt rollback", err)
		}
		if _, err := f.admins[1].Exec(f.ctx, `DROP TRIGGER fixture_fail_role_receipt ON app.operator_role_receipts;DROP FUNCTION app.fixture_fail_role_receipt()`); err != nil {
			t.Fatal(err)
		}
		if err := f.repo.ExecuteOperatorRole(f.ctx, c.CommandID); err != nil {
			t.Fatal(err)
		}
		requireOperatorState(t, f, 1, c, 2, true)
	})
	t.Run("lost coordinator ack resumes retained target receipt", func(t *testing.T) {
		owner, _ := accountAdminOwner(t, f, 1, false)
		c := roleCommand(t, f, 0, owner)
		if _, err := f.admins[0].Exec(f.ctx, `CREATE FUNCTION app.fixture_fail_role_ack() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RAISE EXCEPTION 'fixture ack failure' USING ERRCODE='40001';END;$$;
            CREATE TRIGGER fixture_fail_role_ack BEFORE UPDATE ON app.operator_role_workflows FOR EACH ROW EXECUTE FUNCTION app.fixture_fail_role_ack()`); err != nil {
			t.Fatal(err)
		}
		out, err := f.repo.OperatorRole(f.ctx, c)
		if fault.Code(err) != "dependency_unavailable" || out.UserID != "" {
			t.Fatal("uncertain ack leaked result", out, err)
		}
		requireOperatorState(t, f, 1, c, 2, true)
		if _, err := f.admins[0].Exec(f.ctx, `DROP TRIGGER fixture_fail_role_ack ON app.operator_role_workflows;DROP FUNCTION app.fixture_fail_role_ack()`); err != nil {
			t.Fatal(err)
		}
		next, err := postgres.NewRoutedRepository(f.router, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		if err := next.ExecuteOperatorRole(f.ctx, c.CommandID); err != nil {
			t.Fatal(err)
		}
		if out, err := next.OperatorRole(f.ctx, c); err != nil || !out.IsAdmin {
			t.Fatal(out, err)
		}
		requireOperatorState(t, f, 1, c, 2, true)
		if _, err := f.admins[0].Exec(f.ctx, `UPDATE app.operator_role_workflows SET command='{}' WHERE id=$1`, c.CommandID); err == nil {
			t.Fatal("workflow binding mutable")
		}
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE app.operator_role_receipts SET result='{}' WHERE id=$1`, c.CommandID); err == nil {
			t.Fatal("target receipt mutable")
		}
	})
	t.Run("accepted command resumes after target fence", func(t *testing.T) {
		owner, _ := accountAdminOwner(t, f, 1, false)
		c := roleCommand(t, f, 0, owner)
		bucket, _ := shards.OwnerBucket(owner)
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		out, err := f.repo.OperatorRole(f.ctx, c)
		if fault.Code(err) != "dependency_unavailable" || out.UserID != "" {
			t.Fatal("fenced target", out, err)
		}
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		if err := f.repo.ExecuteOperatorRole(f.ctx, c.CommandID); err != nil {
			t.Fatal(err)
		}
		requireOperatorState(t, f, 1, c, 2, true)
	})
	t.Run("later user version fences deferred grant", func(t *testing.T) {
		owner, _ := accountAdminOwner(t, f, 1, false)
		earlier := roleCommand(t, f, 0, owner)
		bucket, _ := shards.OwnerBucket(owner)
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		if _, err := f.repo.OperatorRole(f.ctx, earlier); fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		later := roleCommand(t, f, 0, owner)
		later.Action = "revoke-admin"
		if out, err := f.repo.OperatorRole(f.ctx, later); err != nil || out.IsAdmin {
			t.Fatal(out, err)
		}
		if err := f.repo.ExecuteOperatorRole(f.ctx, earlier.CommandID); err != nil {
			t.Fatal(err)
		}
		if out, err := f.repo.OperatorRole(f.ctx, earlier); fault.Code(err) != "version_conflict" || out.UserID != "" {
			t.Fatal("deferred grant replaced newer state", out, err)
		}
		requireOperatorState(t, f, 1, later, 2, false)
	})
	owner, _ := accountAdminOwner(t, f, 1, false)
	healthy := roleCommand(t, f, 1, owner)
	raw, err := json.Marshal(healthy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "operator-healthy.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestOperatorRoleWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_operator")
	_, router := identityRouter(t, fixture)
	repo, err := postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "operator-healthy.json"))
	if err != nil {
		t.Fatal(err)
	}
	var c wire.RoleCommand
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	started := time.Now()
	out, err := repo.OperatorRole(ctx, c)
	if err != nil || !out.IsAdmin || out.UserID != c.OwnerID {
		t.Fatal("healthy operator path depends on A", out, err)
	}
	t.Logf("Healthy coordinator and target completed role command in %s with A physically paused", time.Since(started))
}
