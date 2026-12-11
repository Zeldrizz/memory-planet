//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/placementcheck"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestVerifyLegacyIdentityPlacement(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	spec := shards.Spec{
		Format: 1, MapVersion: 1, Service: "identity", RecoveryEpoch: fixture.Epoch,
		Shards: []shards.Endpoint{
			{ID: "shard-a", DSNFile: "a.dsn"},
			{ID: "shard-b", DSNFile: "b.dsn"},
		},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1},
		},
	}
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	sourceDSN, source := newIdentityDB(t, ctx, fixture.Nodes[0])
	targets := make(map[string]*pgx.Conn, len(fixture.Nodes))
	dsns := make(map[string]string, len(fixture.Nodes))
	for i, endpoint := range catalog.Endpoints() {
		dsn, target := newIdentityDB(t, ctx, fixture.Nodes[i])
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		dsns[endpoint.ID] = dsn
		if err := os.WriteFile(filepath.Join(dir, endpoint.DSNFile), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
		targets[endpoint.ID] = target
	}
	// Select one distinct owner for each primary rather than depending on a
	// particular UUID library fixture or random placement.
	owners := make(map[string]string, len(targets))
	for i := 1; len(owners) < len(targets) && i <= 32; i++ {
		owner := fmt.Sprintf("10000000-0000-0000-0000-%012d", i)
		route, err := catalog.Owner(owner)
		if err != nil {
			t.Fatal(err)
		}
		owners[route.ShardID] = owner
	}
	if len(owners) != len(targets) {
		t.Fatal("two distinct owner placements required")
	}
	var sessionIndex *pgx.Conn
	var selectedSession []byte
	for index, endpoint := range catalog.Endpoints() {
		row := fixtureAccount{
			owner: owners[endpoint.ID], email: "fixture_" + endpoint.ID + "@example.test",
			handle: fmt.Sprintf("fixture_%d", index), session: uuid.NewString(), challenge: uuid.NewString(),
			sessionHash:   bytes.Repeat([]byte{byte(index + 1)}, 32),
			challengeHash: bytes.Repeat([]byte{byte(index + 21)}, 32),
		}
		for _, conn := range []*pgx.Conn{source, targets[endpoint.ID]} {
			seedPlacementAccount(t, ctx, conn, row)
		}
		for kind, login := range map[string]string{"email": row.email, "handle": row.handle} {
			bucket, err := registration.PrincipalBucket(kind, login)
			if err != nil {
				t.Fatal(err)
			}
			route, _ := catalog.Bucket(bucket)
			execPlacementFixture(t, ctx, targets[route.ShardID], `INSERT INTO app.login_directory(kind,login,owner_id,command_id,state)
				VALUES($1,$2,$3,gen_random_uuid(),'ACTIVE')`, kind, login, row.owner)
		}
		for purpose, hash := range map[string][]byte{identity.SessionPurpose: row.sessionHash, identity.VerifyPurpose: row.challengeHash} {
			bucket, err := (identity.TokenLookup{Bucket: -1, Hash: hash, Purpose: purpose, Legacy: true}).LegacyLocatorBucket()
			if err != nil {
				t.Fatal(err)
			}
			route, _ := catalog.Bucket(bucket)
			indexDB := targets[route.ShardID]
			execPlacementFixture(t, ctx, indexDB, `INSERT INTO app.legacy_token_locators(purpose,token_hash,owner_id)
				VALUES($1,$2,$3)`, purpose, hash, row.owner)
			if index == 0 && purpose == identity.SessionPurpose {
				sessionIndex, selectedSession = indexDB, hash
			}
		}
	}

	set := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := placementcheck.Compare(ctx, sourceDSN, set.SetID, catalog, dir); !errors.Is(err, placementcheck.ErrSourceCut) {
		t.Fatal("verification accepted equal rows from an unfrozen source", err)
	}
	if _, err := recovery.Change(ctx, source, set, true); err != nil {
		t.Fatal(err)
	}
	if _, err := placementcheck.Compare(ctx, sourceDSN, uuid.NewString(), catalog, dir); !errors.Is(err, placementcheck.ErrSourceCut) {
		t.Fatal("verification accepted a different frozen set", err)
	}
	if _, err := placementcheck.Compare(ctx, sourceDSN, set.SetID, catalog, dir); err == nil ||
		!strings.Contains(err.Error(), "no recorded staging source") {
		t.Fatal("verification accepted unbound targets with equal rows", err)
	}
	var sourceDatabase string
	if err := source.QueryRow(ctx, `SELECT database_id::text FROM runtime.recovery_barrier WHERE singleton`).Scan(&sourceDatabase); err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		execPlacementFixture(t, ctx, target, `INSERT INTO runtime.legacy_stage_source
			(source_database_id,source_set_id,source_barrier_epoch) VALUES($1,$2,$3)`, sourceDatabase, set.SetID, set.Epoch)
	}
	result, err := placementcheck.Compare(ctx, sourceDSN, set.SetID, catalog, dir)
	if err != nil {
		t.Fatal(err)
	}
	if result.Shards != 2 || result.Rows["users"] != 2 || result.Rows["user credentials"] != 2 ||
		result.Rows["sessions"] != 2 || result.Rows["email tokens"] != 2 ||
		result.Rows["account administrators"] != 2 || result.Rows["login directory"] != 4 ||
		result.Rows["legacy token locators"] != 4 {
		t.Fatalf("unexpected verification totals: %+v", result)
	}
	reject := func(source, fragment string) {
		t.Helper()
		result, err := placementcheck.Compare(ctx, source, set.SetID, catalog, dir)
		if err == nil || !strings.Contains(err.Error(), fragment) || result.Shards != 0 || result.Rows != nil {
			t.Fatalf("expected %q, got %+v and %v", fragment, result, err)
		}
	}
	reject(dsns["shard-a"], "complete unsharded")
	bucket, err := catalog.Owner(owners["shard-b"])
	if err != nil {
		t.Fatal(err)
	}
	execPlacementFixture(t, ctx, targets["shard-b"], `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, bucket.Bucket)
	if _, err := placementcheck.Compare(ctx, sourceDSN, set.SetID, catalog, dir); !errors.Is(err, placementcheck.ErrTargetPlacement) {
		t.Fatal("verification accepted equal data with a fenced target bucket", err)
	}
	execPlacementFixture(t, ctx, targets["shard-b"], `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, bucket.Bucket)

	execPlacementFixture(t, ctx, sessionIndex, `UPDATE app.legacy_token_locators SET owner_id=$1
		WHERE purpose='SESSION' AND token_hash=$2`, owners["shard-b"], selectedSession)
	reject(sourceDSN, "legacy token locators differs")
	execPlacementFixture(t, ctx, sessionIndex, `UPDATE app.legacy_token_locators SET owner_id=$1
		WHERE purpose='SESSION' AND token_hash=$2`, owners["shard-a"], selectedSession)

	execPlacementFixture(t, ctx, targets["shard-b"], `UPDATE app.user_credentials SET version=version+1 WHERE user_id=$1`, owners["shard-b"])
	reject(sourceDSN, "user credentials differs")
	execPlacementFixture(t, ctx, targets["shard-b"], `UPDATE app.user_credentials SET version=version-1 WHERE user_id=$1`, owners["shard-b"])

	execPlacementFixture(t, ctx, targets["shard-b"], `INSERT INTO app.users(id,email_normalized,handle,display_name)
		VALUES($1,'duplicate@example.test','duplicate','Duplicate placement')`, owners["shard-a"])
	reject(sourceDSN, "row belongs to a different shard")
}

type fixtureAccount struct {
	owner, email, handle, session, challenge string
	sessionHash, challengeHash               []byte
}

func seedPlacementAccount(t *testing.T, ctx context.Context, conn *pgx.Conn, row fixtureAccount) {
	t.Helper()
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.users(id,email_normalized,handle,display_name,state,created_at,updated_at)
		VALUES($1,$2,$3,'Synthetic Account','ACTIVE','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z')`, row.owner, row.email, row.handle)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.user_credentials(user_id,password_hash,password_changed_at)
		VALUES($1,'synthetic-hash','2025-01-01T00:00:00Z')`, row.owner)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.sessions(id,user_id,token_hash,csrf_key_id,auth_version,
		created_at,last_seen_at,idle_expires_at,absolute_expires_at)
		VALUES($1,$2,$3,'fixture',1,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z','2025-01-02T00:00:00Z','2025-01-03T00:00:00Z')`, row.session, row.owner, row.sessionHash)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.email_tokens(id,user_id,token_hash,purpose,email_snapshot,auth_version_at_issue,created_at,expires_at)
		VALUES($1,$2,$3,'VERIFY_EMAIL',$4,1,'2025-01-01T00:00:00Z','2025-01-02T00:00:00Z')`, row.challenge, row.owner, row.challengeHash, row.email)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.account_administrators(user_id,granted_at,principal)
		VALUES($1,'2025-01-01T00:00:00Z','fixture')`, row.owner)
}

func newIdentityDB(t *testing.T, ctx context.Context, node testkit.SQLShardNode) (string, *pgx.Conn) {
	t.Helper()
	return preparePlacementDB(t, ctx, node, migrations.Apply)
}

func preparePlacementDB(t *testing.T, ctx context.Context, node testkit.SQLShardNode,
	apply func(context.Context, string) error,
) (string, *pgx.Conn) {
	t.Helper()
	name := pgx.Identifier{"placement_" + strings.ReplaceAll(uuid.NewString(), "-", "")}.Sanitize()
	admin, err := pgx.Connect(ctx, node.AdminDSN)
	if err != nil {
		t.Fatal("fixture database administration unavailable")
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = admin.Close(cleanup)
	})
	execPlacementFixture(t, ctx, admin, "CREATE DATABASE "+name+" OWNER mp_identity_owner")
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP DATABASE "+name); err != nil {
			t.Error("could not clean up placement fixture")
		}
	})
	config, err := pgx.ParseConfig(node.MigrationDSN)
	if err != nil {
		t.Fatal("fixture migration DSN unavailable")
	}
	dsn := strings.Replace(node.MigrationDSN, "/"+config.Database+"?", "/"+strings.Trim(name, `"`)+"?", 1)
	if dsn == node.MigrationDSN {
		t.Fatal("fixture DSN cannot be scoped to its new database")
	}
	conn, err := shards.OpenMigration(ctx, dsn, "identity")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	})
	execPlacementFixture(t, ctx, conn, `SET ROLE mp_identity_owner;
		CREATE SCHEMA app;
		CREATE SCHEMA runtime;
		GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime`)
	if err := apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	return dsn, conn
}

func execPlacementFixture(t *testing.T, ctx context.Context, conn *pgx.Conn, statement string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(ctx, statement, args...); err != nil {
		t.Fatal(err)
	}
}

func TestStageLegacyIdentityBeforeReadiness(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity")
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	catalog, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 1, Service: "identity", RecoveryEpoch: fixture.Epoch,
		Shards: []shards.Endpoint{
			{ID: "shard-a", DSNFile: "a.dsn"},
			{ID: "shard-b", DSNFile: "b.dsn"},
		},
		Placements: []shards.Placement{
			{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1},
			{First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	stageTarget := func(i int) *pgx.Conn {
		t.Helper()
		endpoint := catalog.Endpoints()[i]
		dsn, db := newIdentityDB(t, ctx, fixture.Nodes[i])
		if err := shards.Initialize(ctx, dsn, catalog, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, endpoint.DSNFile), []byte(dsn), 0600); err != nil {
			t.Fatal(err)
		}
		return db
	}
	targets := map[string]*pgx.Conn{"shard-a": stageTarget(0), "shard-b": stageTarget(1)}
	sourceDSN, source := legacyPlacementDB(t, ctx, fixture.Nodes[0])
	row := fixtureAccount{
		owner: "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93", email: "legacy@example.test", handle: "legacy_fixture",
		session: uuid.NewString(), challenge: uuid.NewString(),
		sessionHash: bytes.Repeat([]byte{9}, 32), challengeHash: bytes.Repeat([]byte{10}, 32),
	}
	seedPlacementAccount(t, ctx, source, row)
	execPlacementFixture(t, ctx, source, `UPDATE app.sessions SET revoked_at='2025-01-02T00:00:00Z' WHERE id=$1`, row.session)
	execPlacementFixture(t, ctx, source, `INSERT INTO app.account_provisioning(owner_id,state,memories_done,media_done)
		VALUES($1,'SUCCEEDED',true,true)`, row.owner)
	ownerRoute, err := catalog.Owner(row.owner)
	if err != nil {
		t.Fatal(err)
	}
	var tombstone string
	for i := 1; i < 32; i++ {
		candidate := fmt.Sprintf("10000000-0000-0000-0000-%012d", i)
		route, err := catalog.Owner(candidate)
		if err != nil {
			t.Fatal(err)
		}
		if route.ShardID != ownerRoute.ShardID {
			tombstone = candidate
			break
		}
	}
	if tombstone == "" {
		t.Fatal("fixture requires cross-shard audit actor")
	}
	execPlacementFixture(t, ctx, source, `INSERT INTO app.users(id,display_name,state,deleted_at)
		VALUES($1,'Deleted fixture','DELETED','2025-01-01T00:00:00Z')`, tombstone)
	historical := seedPlacementHistory(t, ctx, source, row, tombstone, fixture.Epoch)
	transport := seedPlacementTransport(t, ctx, source, row.owner, tombstone, historical.workflow)
	remoteID := uuid.NewString()
	journalKeys := securetoken.Keyring{Current: "fixture", Keys: map[string][]byte{"fixture": bytes.Repeat([]byte{6}, 32)}}
	payload := json.RawMessage(fmt.Sprintf(`{"memory_id":%q}`, uuid.NewString()))
	envelope, err := privacysink.Encrypt(journalKeys, privacy.Intent{ID: remoteID, OwnerID: row.owner,
		Producer: "memories", Generation: 1, Action: "MEMORY_TRASH", Targets: payload, CreatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	journalRecord, err := envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	execPlacementFixture(t, ctx, source, `INSERT INTO app.privacy_replays(event_id,envelope_digest) VALUES($1,$2)`, remoteID, privacy.HexHash(journalRecord))

	set := uuid.NewString()
	if _, err := placementcheck.Stage(ctx, sourceDSN, set, catalog, dir, nil); err == nil {
		t.Fatal("unfrozen source accepted")
	}
	if _, err := recovery.Change(ctx, source, recovery.Fence{SetID: set, Epoch: 1}, true); err != nil {
		t.Fatal(err)
	}
	if _, err := placementcheck.Stage(ctx, sourceDSN, uuid.NewString(), catalog, dir, nil); err == nil {
		t.Fatal("different source cut accepted")
	}

	if _, err := placementcheck.Stage(ctx, sourceDSN, set, catalog, dir, nil); err == nil ||
		!strings.Contains(err.Error(), "original envelope is required") {
		t.Fatal("an ownerless inbox marker was accepted without evidence", err)
	}
	wrong := bytes.Replace(transport.inbox, []byte(`"v":1`), []byte(`"v":2`), 1)
	if _, err := placementcheck.Stage(ctx, sourceDSN, set, catalog, dir, bytes.NewReader(wrong)); err == nil ||
		!strings.Contains(err.Error(), "does not match the retained marker") {
		t.Fatal("an altered envelope was accepted as proof", err)
	}
	if _, err := placementcheck.Stage(ctx, sourceDSN, set, catalog, dir, bytes.NewReader(transport.inbox)); !errors.Is(err, placementcheck.ErrUnboundPrivacyReplay) {
		t.Fatal("an unbound journal record was staged without evidence", err)
	}
	for _, primary := range targets {
		var clean bool
		if err := primary.QueryRow(ctx, `SELECT NOT EXISTS(SELECT FROM app.users)
			AND NOT EXISTS(SELECT FROM runtime.legacy_stage_source)`).Scan(&clean); err != nil || !clean {
			t.Fatal("rejected evidence left a staging source or user rows", err)
		}
	}
	if _, err := recovery.Change(ctx, source, recovery.Fence{SetID: set, Epoch: 1}, false); err != nil {
		t.Fatal(err)
	}
	execPlacementFixture(t, ctx, source, `DELETE FROM app.privacy_replays WHERE event_id=$1`, remoteID)
	set = uuid.NewString()
	if _, err := recovery.Change(ctx, source, recovery.Fence{SetID: set, Epoch: 2}, true); err != nil {
		t.Fatal(err)
	}
	stage := func() {
		t.Helper()
		result, err := placementcheck.Stage(ctx, sourceDSN, set, catalog, dir, bytes.NewReader(transport.inbox))
		if err != nil {
			t.Fatal(err)
		}
		if result.Shards != 2 || result.Rows["users"] != 2 || result.Rows["login_directory"] != 2 ||
			result.Rows["legacy_token_locators"] != 2 || result.Rows["registration_participants"] != 2 ||
			result.Rows["account_registration_receipts"] != 1 || result.Rows["account_provisioning"] != 1 ||
			result.Rows["admin_commands"] != 1 || result.Rows["account_admin_audit"] != 1 ||
			result.Rows["audit_events"] != 1 || result.Rows["jobs"] != 1 || result.Rows["job_attempts"] != 1 ||
			result.Rows["privacy_intents"] != 1 || result.Rows["account_deletions"] != 1 ||
			result.Rows["account_deletion_participants"] != 1 || result.Rows["rate_limits"] != 1 ||
			result.Rows["outbox"] != 1 || result.Rows["inbox"] != 1 || result.Rows["quarantine"] != 1 ||
			result.Rows["rejected_messages"] != 1 || result.Rows["privacy_replays"] != 1 {
			t.Fatal("unexpected staging totals", result.Rows)
		}
		comparison, err := placementcheck.Compare(ctx, sourceDSN, set, catalog, dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"account provisioning", "idempotency records", "audit events",
			"admin commands", "account admin audit", "account deletions", "account deletion participants",
			"privacy intents", "jobs", "job attempts", "rate limits"} {
			if comparison.Rows[name] != 1 {
				t.Fatalf("comparison did not cover %s: %+v", name, comparison.Rows)
			}
		}
	}
	stage()
	// One intact participant and one fresh participant replays an interrupted
	// multi-shard commit without overwriting the first primary.
	targets["shard-b"] = stageTarget(1)
	stage()
	for _, target := range targets {
		var sealed, binding, runtimeAccess bool
		if err := target.QueryRow(ctx, `SELECT EXISTS(SELECT FROM runtime.identity_bootstrap),
			EXISTS(SELECT FROM runtime.legacy_stage_source WHERE source_set_id=$1 AND source_barrier_epoch=2),
			has_table_privilege('mp_identity_runtime','runtime.legacy_stage_source','SELECT,INSERT,UPDATE,DELETE')`, set).
			Scan(&sealed, &binding, &runtimeAccess); err != nil || sealed || !binding || runtimeAccess {
			t.Fatal("staging did not keep its source or crossed the runtime boundary", err)
		}
	}
	ownerDB := targets[ownerRoute.ShardID]
	var linked, revoked bool
	err = ownerDB.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.account_registration_receipts r
		JOIN app.registration_participants p ON p.command_id=r.command_id AND p.payload_hash=r.payload_hash
		WHERE r.owner_id=$1 AND p.role='OWNER' AND p.decision='COMMIT' AND p.bucket=$2),
		EXISTS(SELECT FROM app.sessions WHERE id=$3 AND revoked_at IS NOT NULL)`, row.owner, ownerRoute.Bucket, row.session).Scan(&linked, &revoked)
	if err != nil || !linked || !revoked {
		t.Fatal("registration history or revocation lost", err)
	}
	var historyKept bool
	err = ownerDB.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.audit_events WHERE id=$1 AND actor_id=$2)
		AND EXISTS(SELECT FROM app.admin_commands WHERE id=$3 AND target_id=$2 AND state='SUCCEEDED')
		AND EXISTS(SELECT FROM app.idempotency_records WHERE resource_id=$3 AND safe_result='{"ok":true}'::jsonb)
		AND EXISTS(SELECT FROM app.account_admin_audit WHERE id=17 AND target_id=$2 AND entry_id IS NOT NULL)
		AND EXISTS(SELECT FROM app.jobs j JOIN app.job_attempts a ON j.id=a.job_id
			WHERE j.aggregate_id=$3 AND j.owner_id=$4 AND a.outcome='SUCCEEDED')
		AND (SELECT last_value=18 AND NOT is_called FROM app.account_admin_audit_id_seq)`,
		historical.audit, tombstone, historical.command, row.owner).Scan(&historyKept)
	if err != nil || !historyKept {
		t.Fatal("historical authorship, command result or sequence changed", err)
	}
	var rateKept bool
	if err := targets["shard-b"].QueryRow(ctx, `SELECT hits=3 FROM app.rate_limits WHERE key_hash=$1`,
		bytes.Repeat([]byte{0xff}, 32)).Scan(&rateKept); err != nil || !rateKept {
		t.Fatal("rate limit moved to the wrong bucket", err)
	}
	assertPlacementTransport(t, ctx, catalog, targets, transport, historical.workflow)

	reject := func(table string) {
		t.Helper()
		result, err := placementcheck.Compare(ctx, sourceDSN, set, catalog, dir)
		if err == nil || !strings.Contains(err.Error(), table+" differs from source snapshot") || result.Rows != nil {
			t.Fatalf("expected a %s mismatch, got %+v and %v", table, result, err)
		}
	}
	execPlacementFixture(t, ctx, ownerDB, `UPDATE app.audit_events SET actor_id=owner_id WHERE id=$1`, historical.audit)
	reject("audit events")
	execPlacementFixture(t, ctx, ownerDB, `UPDATE app.audit_events SET actor_id=$2 WHERE id=$1`, historical.audit, tombstone)
	execPlacementFixture(t, ctx, ownerDB, `UPDATE app.job_attempts SET outcome='FAILED'`)
	reject("job attempts")
	execPlacementFixture(t, ctx, ownerDB, `UPDATE app.job_attempts SET outcome='SUCCEEDED'`)
	execPlacementFixture(t, ctx, targets["shard-b"], `DELETE FROM app.rate_limits`)
	reject("rate limits")

	var originalHash string
	if err := ownerDB.QueryRow(ctx, `SELECT payload_hash FROM app.account_registration_receipts WHERE owner_id=$1`, row.owner).Scan(&originalHash); err != nil {
		t.Fatal(err)
	}
	execPlacementFixture(t, ctx, ownerDB, `UPDATE app.account_registration_receipts SET payload_hash=repeat('a',64) WHERE owner_id=$1`, row.owner)
	if _, err := placementcheck.Stage(ctx, sourceDSN, set, catalog, dir, bytes.NewReader(transport.inbox)); err == nil || !strings.Contains(err.Error(), "changed historical account_registration_receipts") {
		t.Fatal("retry accepted a changed registration receipt", err)
	}
	execPlacementFixture(t, ctx, ownerDB, `UPDATE app.account_registration_receipts SET payload_hash=$2 WHERE owner_id=$1`, row.owner, originalHash)
	stage()

	if _, err := recovery.Change(ctx, source, recovery.Fence{SetID: set, Epoch: 2}, false); err != nil {
		t.Fatal(err)
	}
	otherSet := recovery.Fence{SetID: uuid.NewString(), Epoch: 3}
	if _, err := recovery.Change(ctx, source, otherSet, true); err != nil {
		t.Fatal(err)
	}
	if _, err := placementcheck.Stage(ctx, sourceDSN, otherSet.SetID, catalog, dir, bytes.NewReader(transport.inbox)); err == nil ||
		!strings.Contains(err.Error(), "bound to a different frozen source") {
		t.Fatal("staging accepted another freeze of identical data", err)
	}
	if _, err := placementcheck.Compare(ctx, sourceDSN, otherSet.SetID, catalog, dir); err == nil ||
		!strings.Contains(err.Error(), "bound to a different frozen source") {
		t.Fatal("verification accepted another freeze of identical data", err)
	}
}

type historyFixture struct {
	audit, command, workflow string
}

func seedPlacementHistory(t *testing.T, ctx context.Context, conn *pgx.Conn, row fixtureAccount, tombstone, epoch string) historyFixture {
	t.Helper()
	h := historyFixture{audit: uuid.NewString(), command: uuid.NewString()}
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.audit_events(id,owner_id,actor_id,action,entity_type,entity_id)
		VALUES($1,$2,$3,'fixture.saved','account',$2)`, h.audit, row.owner, tombstone)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.admin_commands(id,actor_id,session_id,route_scope,key_hash,request_hash,
		binding_hash,action,target_id,expected_version,parameters,state,result,completed_at)
		VALUES($1,$2,$3,'quota',sha256('k'),sha256('r'),sha256('b'),'quota.override',$4,1,'{}','SUCCEEDED','{"ok":true}',now())`,
		h.command, row.owner, row.session, tombstone)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.idempotency_records(actor_id,route_scope,key_hash,request_hash,resource_id,result_status,safe_result)
		VALUES($1,'quota',sha256('k'),sha256('r'),$2,200,'{"ok":true}')`, row.owner, h.command)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.account_admin_audit(id,actor_id,target_id,action,reason)
		OVERRIDING SYSTEM VALUE VALUES(17,$1,$2,'quota.override','Fixture quota approval')`, row.owner, tombstone)
	job := uuid.NewString()
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count)
		VALUES($1,NULL,'ADMIN_QUOTA','admin_command',$2,'quota-fixture','SUCCEEDED',1)`, job, h.command)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role,started_at,finished_at,outcome)
		VALUES($1,1,gen_random_uuid(),'fixture',now(),now(),'SUCCEEDED')`, job)
	workflow := uuid.NewString()
	h.workflow = workflow
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,state,journal_reference)
		VALUES($1,$2,'ACCOUNT_DELETE','{}',repeat('1',64),'DURABLE',repeat('f',64))`, workflow, tombstone)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.account_deletions(id,owner_id,generation,recovery_epoch,state,completed_at)
		VALUES($1,$2,1,$3,'SUCCEEDED',now())`, workflow, tombstone, epoch)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.account_deletion_participants(workflow_id,participant,fenced,complete)
		VALUES($1,'media',true,true)`, workflow)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.rate_limits(key_hash,window_start,hits)
		VALUES($1,now(),3)`, bytes.Repeat([]byte{0xff}, 32))
	return h
}
