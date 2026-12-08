//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/bootstrap"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

const routedPassword = "SynthetiC_test_password_125!"

var routedOwners = []string{"00000000-0000-0000-0000-000000000001", "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93", "123e4567-e89b-12d3-a456-426614174000"}

func routingKeys() security.Keyring {
	return security.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{7}, 32)}}
}

// Only the read under test is replaced. All SQL/account creation/login operations
// still use the real service implementation and dedicated runtime credentials.
type routedSessionRepository struct {
	identity.Repository
	lookup *postgres.RoutedLookup
}

func (r routedSessionRepository) FindSession(ctx context.Context, key identity.TokenLookup) (identity.Session, error) {
	return r.lookup.FindSession(ctx, key)
}

func identityRouter(t *testing.T, fixture testkit.SQLShardFixture) (*shards.Catalog, *shards.Router) {
	t.Helper()
	return identityRouterWithPoolSize(t, fixture, 1)
}

func identityRouterWithPoolSize(t *testing.T, fixture testkit.SQLShardFixture, connections int32) (*shards.Catalog, *shards.Router) {
	t.Helper()
	spec := shards.Spec{Format: 1, MapVersion: 1, Service: "identity", RecoveryEpoch: fixture.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	catalog, err := shards.NewCatalog(spec)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	for i, node := range fixture.Nodes {
		if err := os.WriteFile(filepath.Join(directory, []string{"a.dsn", "b.dsn"}[i]), []byte(node.RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	options := shards.DefaultOptions()
	options.MaxConnsPerShard = connections
	router, err := shards.Open(t.Context(), catalog, directory, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	return catalog, router
}

func TestIdentityRoutedLookup(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity")
	catalog, router := identityRouter(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	var stores []*postgres.Store
	var admins []*pgx.Conn
	for _, node := range fixture.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal("migration replay", err)
		}
		pool, err := database.Open(ctx, node.RuntimeDSN, "routed-identity-test", 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		store := &postgres.Store{Pool: pool, Epoch: fixture.Epoch}
		if err := store.InTx(ctx, func(tx pgx.Tx) error { return migrations.VerifyRuntimePermissions(ctx, tx) }); err != nil {
			t.Fatal(err)
		}
		stores = append(stores, store)
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal("fixture operator unavailable")
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		admins = append(admins, admin)
	}
	genesisNodes := []bootstrap.Node{}
	for _, node := range fixture.Nodes {
		genesisNodes = append(genesisNodes, bootstrap.Node{ID: node.ID, DSN: node.MigrationDSN})
	}
	if _, err := bootstrap.Genesis(ctx, catalog, genesisNodes); err != nil {
		t.Fatal("verified identity genesis", err)
	}
	if _, err := stores[0].Pool.Exec(ctx, `UPDATE app.legacy_token_locators SET owner_id=owner_id`); err == nil {
		t.Fatal("runtime can rewrite operator-owned legacy routing")
	}
	hash, err := identity.HashPassword(routedPassword)
	if err != nil {
		t.Fatal(err)
	}
	for index, owner := range routedOwners {
		node := index
		if index == 2 {
			node = 0
		}
		input := identity.Registration{ID: owner, Email: []string{"identity_a@example.test", "identity_b@example.test", "identity_neighbor@example.test"}[index], Handle: []string{"identity_a", "identity_b", "identity_neighbor"}[index], DisplayName: "Sharded account", Locale: "ru"}
		challenge := identity.EmailChallenge{TokenHash: security.Hash(uuid.NewString()), Purpose: identity.VerifyPurpose, EncryptedMail: []byte("synthetic encrypted fixture"), KeyID: "test", ExpiresAt: time.Now().Add(time.Hour)}
		if err := stores[node].Register(ctx, input, hash, challenge); err != nil {
			t.Fatal(err)
		}
		if _, err := admins[node].Exec(ctx, `UPDATE app.users SET state='ACTIVE',provisioned_at=now(),email_verified_at=now() WHERE id=$1`, owner); err != nil {
			t.Fatal(err)
		}
	}
	lookup, err := postgres.NewRoutedLookup(router)
	if err != nil {
		t.Fatal(err)
	}
	sessionAuth, err := identity.NewService(routedSessionRepository{Repository: stores[0], lookup: lookup}, routingKeys(), routingKeys(), "http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	sessions := []identity.LoginResult{}
	var statuses []wire.SessionStatus
	for index, email := range []string{"identity_a@example.test", "identity_b@example.test"} {
		local, err := identity.NewService(stores[index], routingKeys(), routingKeys(), "http://localhost:8080")
		if err != nil {
			t.Fatal(err)
		}
		login, err := local.Login(ctx, email, routedPassword)
		if err != nil {
			t.Fatal(err)
		}
		session, csrf, err := sessionAuth.Authenticate(ctx, login.Token)
		if err != nil || session.User.ID != routedOwners[index] || csrf != login.CSRF {
			t.Fatal("signed session chose wrong owner", session.User.ID, err)
		}
		status := wire.SessionStatus{UserID: session.User.ID, SessionID: session.ID, AuthVersion: session.User.AuthVersion}
		if err := lookup.SessionActive(ctx, status); err != nil {
			t.Fatal("delegated session not active", err)
		}
		statuses = append(statuses, status)
		sessions = append(sessions, login)
	}
	batch, err := lookup.AccountStatusBatch(ctx, []string{routedOwners[1], routedOwners[0], routedOwners[0], routedOwners[2]})
	if err != nil || len(batch.Items) != 3 || batch.Items[0].ID != routedOwners[0] || batch.Items[1].ID != routedOwners[2] || batch.Items[2].ID != routedOwners[1] {
		t.Fatal("batch merge did not deduplicate/sort", batch, err)
	}
	profiles, err := lookup.ProfilesBatch(ctx, routedOwners)
	if err != nil || len(profiles.Items) != 3 {
		t.Fatal("cross-shard profile merge", profiles, err)
	}
	for _, status := range batch.Items {
		if status.Handle == "" || !status.Provisioned || status.State != "ACTIVE" {
			t.Fatal("status/profile facts split", status)
		}
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	entered := false
	if err := router.WithOwners(ctx, []string{routedOwners[0], routedOwners[2]}, func(context.Context, pgx.Tx) error { entered = true; return nil }); !errors.Is(err, shards.ErrRouteUnavailable) || entered {
		t.Fatal("batch callback entered before every owner was guarded", err, entered)
	}
	if out, err := lookup.AccountStatusBatch(ctx, routedOwners); fault.Code(err) != "dependency_unavailable" || len(out.Items) != 0 {
		t.Fatal("partial batch returned as success", out, err)
	}
	if out, err := lookup.AccountStatusBatch(ctx, []string{routedOwners[2]}); err != nil || len(out.Items) != 1 {
		t.Fatal("fenced neighbor invalidated healthy same-primary owner", out, err)
	}
	if _, _, err := sessionAuth.Authenticate(ctx, sessions[0].Token); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("signed cookie bypassed route fence", err)
	}
	if session, _, err := sessionAuth.Authenticate(ctx, sessions[1].Token); err != nil || session.User.ID != routedOwners[1] {
		t.Fatal("unrelated signed session blocked", err)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}

	for attempt := 1; attempt <= 3; attempt++ {
		allowed, err := lookup.HitRateLimit(ctx, bytes.Repeat([]byte{240}, 32), time.Minute, 2)
		if err != nil || allowed != (attempt <= 2) {
			t.Fatal("distributed pre-login limit", allowed, err)
		}
	}
	// The advisory refresh deliberately hits a real row lock. Its timeout must
	// not abort the already completed, authoritative authentication read.
	if _, err := admins[1].Exec(ctx, `UPDATE app.sessions SET last_seen_at=now()-interval '1 hour' WHERE user_id=$1`, routedOwners[1]); err != nil {
		t.Fatal(err)
	}
	blocker, err := admins[1].Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.Exec(ctx, `SELECT FROM app.sessions WHERE user_id=$1 FOR UPDATE`, routedOwners[1]); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	session, _, authErr := sessionAuth.Authenticate(ctx, sessions[1].Token)
	_ = blocker.Rollback(ctx)
	if authErr != nil || session.User.ID != routedOwners[1] || time.Since(started) > time.Second {
		t.Fatal("optional activity write broke authentication", authErr, time.Since(started))
	}

	// An old opaque token has exactly one hash locator. Missing or corrupt
	// mappings never cause a scan or expose another account on the same primary.
	legacy, digest, err := security.Token()
	if err != nil {
		t.Fatal(err)
	}
	credential, err := stores[0].CredentialByID(ctx, routedOwners[0])
	if err != nil {
		t.Fatal(err)
	}
	legacySession, err := lookup.CreateSession(ctx, routedOwners[0], credential.User.AuthVersion, digest, "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sessionAuth.Authenticate(ctx, legacy); fault.Code(err) != "authentication_required" {
		t.Fatal("unindexed legacy token scanned owner shards", err)
	}
	directoryHash := sha256.Sum256(append([]byte(identity.SessionPurpose+"\x00"), digest...))
	bucket := int(directoryHash[0])<<4 | int(directoryHash[1])>>4
	placement, _ := catalog.Bucket(bucket)
	index := 0
	if placement.ShardID == "shard-b" {
		index = 1
	}
	if _, err := admins[index].Exec(ctx, `INSERT INTO app.legacy_token_locators(purpose,token_hash,owner_id) VALUES($1,$2,$3)`, identity.SessionPurpose, digest, routedOwners[0]); err != nil {
		t.Fatal(err)
	}
	if out, _, err := sessionAuth.Authenticate(ctx, legacy); err != nil || out.ID != legacySession.ID {
		t.Fatal("legacy locator did not route correctly", err)
	}
	if _, err := admins[index].Exec(ctx, `UPDATE app.legacy_token_locators SET owner_id=$3 WHERE purpose=$1 AND token_hash=$2`, identity.SessionPurpose, digest, routedOwners[2]); err != nil {
		t.Fatal(err)
	}
	if out, _, err := sessionAuth.Authenticate(ctx, legacy); err == nil || out.ID != "" {
		t.Fatal("wrong same-shard locator leaked another owner", out, err)
	}
	// The real mail payload carries an owner-bound reset token. Routing and
	// consumption must update only B and invalidate that one challenge.
	localB, err := identity.NewService(stores[1], routingKeys(), routingKeys(), "http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	if err := localB.RequestChallenge(ctx, "identity_b@example.test", identity.ResetPurpose); err != nil {
		t.Fatal(err)
	}
	resetToken := latestRoutedMailToken(t, ctx, stores[1], routedOwners[1])
	ownerBucket, _ := shards.OwnerBucket(routedOwners[1])
	resetKey := identity.TokenLookup{Bucket: ownerBucket, Hash: security.Hash(resetToken), Purpose: identity.ResetPurpose}
	if credential, err := lookup.ChallengeCredential(ctx, resetKey, identity.ResetPurpose); err != nil || credential.User.ID != routedOwners[1] {
		t.Fatal("routed reset challenge", credential.User.ID, err)
	}
	newHash, err := identity.HashPassword("AnotheR_test_password_145!")
	if err != nil {
		t.Fatal(err)
	}
	if err := lookup.ResetPassword(ctx, resetKey, newHash); err != nil {
		t.Fatal("routed password reset", err)
	}
	if _, err := lookup.ChallengeCredential(ctx, resetKey, identity.ResetPurpose); fault.Code(err) != "invalid_token" {
		t.Fatal("consumed reset token accepted", err)
	}
	updated, err := lookup.CredentialByID(ctx, routedOwners[1])
	if err != nil || !identity.CheckPassword("AnotheR_test_password_145!", updated.PasswordHash) {
		t.Fatal("password reset did not reach owner B", err)
	}
	if session, _, err := sessionAuth.Authenticate(ctx, sessions[0].Token); err != nil || session.User.ID != routedOwners[0] {
		t.Fatal("B reset affected unrelated A session", err)
	}
	if err := lookup.RevokeAllSessions(ctx, routedOwners[1]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sessionAuth.Authenticate(ctx, sessions[1].Token); fault.Code(err) != "authentication_required" {
		t.Fatal("revoked session accepted", err)
	}
	if err := lookup.SessionActive(ctx, statuses[1]); fault.Code(err) != "authentication_required" {
		t.Fatal("revoked delegation still active", err)
	}
	t.Log("Real two-primary Identity lookup: signed cookies, bounded complete batches, same-primary bucket isolation, advisory refresh lock timeout, strict legacy locator and revocation passed")
}

func TestIdentityLookupWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity")
	_, router := identityRouter(t, fixture)
	lookup, err := postgres.NewRoutedLookup(router)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	out, err := lookup.AccountStatusBatch(ctx, []string{routedOwners[1]})
	if err != nil || len(out.Items) != 1 || out.Items[0].ID != routedOwners[1] {
		t.Fatal("healthy Identity shard depends on paused primary", out, err)
	}
	if allowed, err := lookup.HitRateLimit(ctx, bytes.Repeat([]byte{241}, 32), time.Minute, 10); err != nil || !allowed {
		t.Fatal("healthy pre-login limit depends on paused primary", allowed, err)
	}
	// Both shards are required here: returning just B would be a false success.
	out, err = lookup.AccountStatusBatch(ctx, []string{routedOwners[0], routedOwners[1]})
	if err == nil || len(out.Items) != 0 {
		t.Fatal("paused required shard produced partial success", out, err)
	}
	encoded, _ := json.Marshal(out)
	if bytes.Contains(encoded, []byte(routedOwners[1])) {
		t.Fatal("failed response retained partial private rows")
	}
}

func latestRoutedMailToken(t *testing.T, ctx context.Context, store *postgres.Store, owner string) string {
	t.Helper()
	var sealed []byte
	var keyID string
	if err := store.Pool.QueryRow(ctx, `SELECT sensitive_payload_encrypted,sensitive_payload_key_id
  FROM app.jobs WHERE owner_id=$1 AND kind='MAIL' ORDER BY created_at DESC,id DESC LIMIT 1`, owner).Scan(&sealed, &keyID); err != nil {
		t.Fatal(err)
	}
	plain, err := routingKeys().Open(keyID, sealed, "memory-planet/mail/v1")
	if err != nil {
		t.Fatal(err)
	}
	var payload struct{ Body string }
	if err := json.Unmarshal(plain, &payload); err != nil {
		t.Fatal(err)
	}
	_, fragment, found := strings.Cut(payload.Body, "#token=")
	if !found || len(strings.Fields(fragment)) == 0 {
		t.Fatal("mail token fragment missing")
	}
	return strings.Fields(fragment)[0]
}
