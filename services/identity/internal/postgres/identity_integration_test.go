//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/provisioning"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/testkit"
)

func fixtureStore(t *testing.T) (*postgres.Store, *pgxpool.Pool) {
	t.Helper()
	fixture := testkit.OwnedDatabase(t, "identity")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for range 2 {
		if err := migrations.Apply(ctx, fixture.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	migration, err := pgxpool.New(ctx, fixture.MigrationDSN)
	if err != nil {
		t.Fatal("open migration fixture pool")
	}
	t.Cleanup(migration.Close)
	pool, err := database.Open(ctx, fixture.RuntimeDSN, "identity-test", 5)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &postgres.Store{Pool: pool, Epoch: fixture.RecoveryEpoch}, migration
}

type participantFunc func(context.Context, wire.ProvisionCommand) error

func (f participantFunc) Provision(ctx context.Context, command wire.ProvisionCommand) error {
	return f(ctx, command)
}

func TestAuthenticationProvisioningAndRevocation(t *testing.T) {
	store, admin := fixtureStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	keys := security.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}}
	auth, err := identity.NewService(store, keys, keys, "http://localhost:8088")
	if err != nil {
		t.Fatal(err)
	}
	email := "migration_" + strings.ReplaceAll(uuid.NewString(), "-", "") + "@example.test"
	input := identity.Registration{
		Email:       email,
		Handle:      "ms_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:20],
		DisplayName: "Synthetic migration user",
		Password:    "SynthetiC_password_125!",
		Locale:      "ru",
	}
	if err := auth.Register(ctx, input); err != nil {
		t.Fatal(err)
	}
	credential, err := store.CredentialByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	owner := credential.User.ID
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// Remove only the exact synthetic account created above; no fixture reset.
		for _, statement := range []string{
			`DELETE FROM app.job_attempts WHERE job_id IN(SELECT id FROM app.jobs WHERE owner_id=$1)`,
			`DELETE FROM app.jobs WHERE owner_id=$1`, `DELETE FROM app.account_provisioning WHERE owner_id=$1`,
			`DELETE FROM app.sessions WHERE user_id=$1`, `DELETE FROM app.email_tokens WHERE user_id=$1`,
			`DELETE FROM app.user_credentials WHERE user_id=$1`, `DELETE FROM app.users WHERE id=$1`,
		} {
			if _, err := admin.Exec(cleanup, statement, owner); err != nil {
				t.Error(err)
			}
		}
	})
	if err := auth.Register(ctx, input); err != nil {
		t.Fatal("duplicate registration lost generic outcome", err)
	}
	var count int
	if err := store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.account_provisioning WHERE owner_id=$1`, owner).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatal("duplicate provisioning")
	}
	var encrypted []byte
	var keyID string
	if err := store.Pool.QueryRow(ctx, `SELECT sensitive_payload_encrypted,sensitive_payload_key_id FROM app.jobs WHERE owner_id=$1 AND kind='MAIL'`, owner).
		Scan(&encrypted, &keyID); err != nil {
		t.Fatal(err)
	}
	plaintext, err := keys.Open(keyID, encrypted, "memory-planet/mail/v1")
	if err != nil {
		t.Fatal(err)
	}
	var payload struct{ Body string }
	if err := json.Unmarshal(plaintext, &payload); err != nil {
		t.Fatal(err)
	}
	token := strings.Split(strings.Split(payload.Body, "#token=")[1], "\n")[0]
	if err := auth.Verify(ctx, token, "wrong password"); fault.Code(err) != "invalid_credentials" {
		t.Fatalf("wrong password: %v", err)
	}
	// A verified email cannot bypass the incomplete cross-service setup.
	if err := auth.Verify(ctx, token, input.Password); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Login(ctx, email, input.Password); err == nil {
		t.Fatal("unprovisioned account obtained session")
	}
	if job, err := store.Claim(ctx, []string{"MAIL"}, "identity-mail"); err != nil || job != nil {
		t.Fatal("mail sent before provisioning", err)
	}
	memoriesCalls, mediaCalls := 0, 0
	coordinator := provisioning.Coordinator{Repository: store,
		Memories: participantFunc(func(_ context.Context, c wire.ProvisionCommand) error {
			if c.OwnerID != owner || c.RecoveryEpoch != store.Epoch {
				return errors.New("wrong command binding")
			}
			memoriesCalls++
			return nil
		}), Media: participantFunc(func(_ context.Context, c wire.ProvisionCommand) error {
			mediaCalls++
			if mediaCalls == 1 {
				return errors.New("temporary outage")
			}
			return nil
		})}
	if work, err := coordinator.Once(ctx); !work || err == nil {
		t.Fatal("participant failure not recorded")
	}
	if _, err := store.Pool.Exec(
		ctx,
		`UPDATE app.account_provisioning SET available_at=now() WHERE owner_id=$1`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	if work, err := coordinator.Once(ctx); !work || err != nil {
		t.Fatal("provisioning did not resume", err)
	}
	if memoriesCalls != 1 || mediaCalls != 2 {
		t.Fatal("already acknowledged provisioning step repeated")
	}
	result, err := auth.Login(ctx, email, input.Password)
	if err != nil {
		t.Fatal(err)
	}
	session, csrf, err := auth.Authenticate(ctx, result.Token)
	if err != nil || csrf != result.CSRF {
		t.Fatal("session/csrf changed", err)
	}
	status := wire.SessionStatus{UserID: owner, SessionID: session.ID, AuthVersion: session.User.AuthVersion}
	if err := store.SessionActive(ctx, status); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool.Exec(
		ctx,
		`UPDATE app.users SET blocked_at=now() WHERE id=$1`,
		owner,
	); err != nil {
		t.Fatal(err)
	}
	if err := store.SessionActive(ctx, status); fault.Code(err) != "authentication_required" {
		t.Fatal("blocked account remains authorized")
	}
	if _, err := auth.Login(ctx, email, input.Password); fault.Code(err) != "account_blocked" {
		t.Fatal("blocked account logged in")
	}
	if _, err := store.Pool.Exec(ctx, `UPDATE app.users SET blocked_at=NULL WHERE id=$1`, owner); err != nil {
		t.Fatal(err)
	}
	if err := auth.ChangePassword(ctx, owner, input.Password, "New_SynthetiC_password_123!"); err != nil {
		t.Fatal(err)
	}
	if err := store.SessionActive(ctx, status); fault.Code(err) != "authentication_required" {
		t.Fatal("password change left delegation active")
	}
	if _, _, err := auth.Authenticate(ctx, result.Token); fault.Code(err) != "authentication_required" {
		t.Fatal("old browser session active")
	}
	if _, err := auth.Login(ctx, email, "New_SynthetiC_password_123!"); err != nil {
		t.Fatal(err)
	}
}
