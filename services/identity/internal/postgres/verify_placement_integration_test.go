//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/placementcheck"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/identity/migrations"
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

	result, err := placementcheck.Compare(ctx, sourceDSN, catalog, dir)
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
		result, err := placementcheck.Compare(ctx, source, catalog, dir)
		if err == nil || !strings.Contains(err.Error(), fragment) || result.Shards != 0 || result.Rows != nil {
			t.Fatalf("expected %q, got %+v and %v", fragment, result, err)
		}
	}
	reject(dsns["shard-a"], "complete unsharded")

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
	if err := migrations.Apply(ctx, dsn); err != nil {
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
