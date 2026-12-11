//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	command "memoryplanet/contracts/command"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func releasePrincipal(t *testing.T, f registrationFixture, kind, prefix string, node int) string {
	t.Helper()
	for n := range 100000 {
		value := fmt.Sprintf("%s_%d", prefix, n)
		if kind == "email" {
			value += "@example.test"
		}
		b, err := registration.PrincipalBucket(kind, value)
		if err != nil {
			t.Fatal(err)
		}
		if f.node(b) == node {
			return value
		}
	}
	t.Fatal("could not select a fixture bucket")
	return ""
}

func releasePayload(t *testing.T, f registrationFixture, email, handle string, node int) registration.Payload {
	t.Helper()
	p := f.payload(t, email, handle)
	for {
		b, _ := shards.OwnerBucket(p.Owner)
		if f.node(b) == node {
			return p
		}
		p.Owner = uuid.NewString()
		p.Registration.ID = p.Owner
	}
}

func releaseClaim(t *testing.T, f registrationFixture, workflow string) deletion.Work {
	t.Helper()
	for range shards.BucketCount/64 + 2 {
		work, err := f.repo.ClaimDeletion(f.ctx)
		if errors.Is(err, deletion.ErrEmpty) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if work.Command.WorkflowID != workflow {
			t.Fatal("wrong deletion claimed", work.Command.WorkflowID)
		}
		return work
	}
	t.Fatal("deletion not claimed after a complete bucket scan")
	return deletion.Work{}
}

func releaseAccount(t *testing.T, f registrationFixture, p registration.Payload) (deletion.Work, registration.Work, *pgx.Conn, int) {
	t.Helper()
	engine := f.store.Engine()
	if err := engine.Start(f.ctx, p); err != nil {
		t.Fatal(err)
	}
	original := f.claim(t)
	if original.Binding.Owner != p.Owner {
		t.Fatal("unexpected registration command")
	}
	if err := f.store.Retry(f.ctx, original); err != nil {
		t.Fatal(err)
	}
	f.retryNow(t, p.Registration.Email)
	f.pump(t, engine, p.Registration.Email)
	bucket, _ := shards.OwnerBucket(p.Owner)
	node := f.node(bucket)
	admin := f.admins[node]
	// Signed email verification is covered by the registration suite. This
	// focused queue fixture supplies a verified, provisioned account, then uses
	// real Service login, session validation and the deletion command.
	if _, err := admin.Exec(f.ctx, `UPDATE app.users SET state='ACTIVE',email_verified_at=now(),provisioned_at=now() WHERE id=$1`, p.Owner); err != nil {
		t.Fatal(err)
	}
	auth, err := identity.NewService(f.repo, routingKeys(), routingKeys(), "http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	login, err := auth.Login(f.ctx, p.Registration.Email, routedPassword)
	if err != nil {
		t.Fatal(err)
	}
	session, _, err := auth.Authenticate(f.ctx, login.Token)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("confirmed account cleanup"))
	result, err := f.repo.DeleteAccount(f.ctx, session, command.Metadata{Scope: "POST /api/v1/me/deletion", Key: uuid.NewString(), Hash: hash[:]}, session.User.Version, session.User.AuthVersion, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := auth.Authenticate(f.ctx, login.Token); fault.Code(err) != "authentication_required" {
		t.Fatal("deleted owner's session remained usable", err)
	}
	work := releaseClaim(t, f, result.OperationID)
	return work, original, admin, node
}

func releaseReceipts(t *testing.T, f registrationFixture, work deletion.Work, skip string) {
	t.Helper()
	c := work.Command
	for _, name := range []string{"memories", "media", "archives", "discovery"} {
		if name == skip {
			continue
		}
		if err := f.repo.RecordDeletionReceipt(f.ctx, work, wire.DeleteReceipt{WorkflowID: c.WorkflowID, OwnerID: c.OwnerID, Generation: c.Generation, RecoveryEpoch: c.RecoveryEpoch, Participant: name, Fenced: true, Complete: true}); err != nil {
			t.Fatal(err)
		}
	}
}
func releaseJournal(t *testing.T, f registrationFixture, admin *pgx.Conn, work deletion.Work) {
	t.Helper()
	// The separate journal integration suite verifies authenticated persistence.
	// This fixture checks the finalizer's SQL admission against its durable fact.
	if _, err := admin.Exec(f.ctx, `UPDATE app.privacy_intents SET state='DURABLE',journal_reference=envelope_hash,acknowledged_at=now() WHERE id=$1`, work.Command.WorkflowID); err != nil {
		t.Fatal(err)
	}
}

func TestRoutedAccountDeletion(t *testing.T) {
	f := registrationDatabase(t)
	t.Run("receipts and journal gate both index release and anonymization", func(t *testing.T) {
		email := releasePrincipal(t, f, "email", "release_gate", 1)
		handle := releasePrincipal(t, f, "handle", "release_gate", 1)
		p := releasePayload(t, f, email, handle, 0)
		work, original, admin, node := releaseAccount(t, f, p)
		releaseReceipts(t, f, work, "media")
		if done, err := f.repo.FinalizeDeletion(f.ctx, work); err != nil || done {
			t.Fatal("released before journal/participants", done, err)
		}
		releaseJournal(t, f, admin, work)
		if done, err := f.repo.FinalizeDeletion(f.ctx, work); err != nil || done {
			t.Fatal("released with missing participant", done, err)
		}
		var held int
		if err := f.emailAdmin(t, email).QueryRow(f.ctx, `SELECT count(*) FROM app.login_directory WHERE owner_id=$1`, p.Owner).Scan(&held); err != nil || held != 2 {
			t.Fatal("indices freed too early", held, err)
		}
		releaseReceipts(t, f, work, "")
		// The legacy local implementation must be unable to bypass index cleanup.
		if done, err := f.locals[node].FinalizeDeletion(f.ctx, work); err == nil || done {
			t.Fatal("old finalizer bypassed login release", done, err)
		}
		proof, err := f.repo.DeletionProofFor(f.ctx, p.Owner, work.Command.WorkflowID)
		if err != nil || proof.Command != work.Command {
			t.Fatal("routed deletion proof", err)
		}
		foreign := uuid.NewString()
		for {
			bucket, _ := shards.OwnerBucket(foreign)
			if f.node(bucket) == node {
				break
			}
			foreign = uuid.NewString()
		}
		if _, err := f.repo.DeletionProofFor(f.ctx, foreign, work.Command.WorkflowID); fault.Code(err) != "resource_not_found" {
			t.Fatal("foreign workflow proof exposed", err)
		}
		if done, err := f.repo.FinalizeDeletion(f.ctx, work); err != nil || !done {
			t.Fatal("cleanup failed", done, err)
		}
		var clean bool
		err = admin.QueryRow(f.ctx, `SELECT u.state='DELETED' AND u.email_normalized IS NULL AND u.handle IS NULL
    AND r.email_done AND r.handle_done AND r.completed_at IS NOT NULL AND r.sealed_payload IS NULL AND r.payload_key_id IS NULL
    AND d.state='SUCCEEDED' FROM app.users u JOIN app.login_releases r ON r.owner_id=u.id
    JOIN app.account_deletions d ON d.id=r.workflow_id WHERE u.id=$1`, p.Owner).Scan(&clean)
		if err != nil || !clean {
			t.Fatal("cleanup evidence or PII retained", clean, err)
		}
		if reserved, err := f.store.ReserveHandle(f.ctx, original); err != nil || reserved {
			t.Fatal("late registration recreated deleted handle", err)
		}
		if err := f.store.StageOwner(f.ctx, original); err == nil {
			t.Fatal("late owner publication not fenced")
		}
		var remaining int
		if err := f.emailAdmin(t, email).QueryRow(f.ctx, `SELECT count(*) FROM app.login_directory WHERE owner_id=$1`, p.Owner).Scan(&remaining); err != nil || remaining != 0 {
			t.Fatal("old indices retained", remaining, err)
		}
		// Both names can be registered by a different owner after completed cleanup.
		next := releasePayload(t, f, email, handle, 1)
		if err := f.store.Engine().Start(f.ctx, next); err != nil {
			t.Fatal(err)
		}
		f.pump(t, f.store.Engine(), email)
		activateReleaseFixtureOwner(t, f, next.Owner)
		if card, err := f.repo.LookupHandle(f.ctx, handle); err != nil || card.ID != next.Owner {
			t.Fatal("released handle not reusable", err)
		}
	})
	for _, kind := range []string{"email", "handle"} {
		t.Run("lost "+kind+" acknowledgement preserves replacement owner", func(t *testing.T) {
			email := releasePrincipal(t, f, "email", "release_retry_"+kind, 1)
			handle := releasePrincipal(t, f, "handle", "release_retry_"+kind, 1)
			p := releasePayload(t, f, email, handle, 0)
			work, _, admin, _ := releaseAccount(t, f, p)
			releaseReceipts(t, f, work, "")
			releaseJournal(t, f, admin, work)
			// Fail an actual owner DB write after the remote DELETE has committed.
			// It remains installed until the fixture explicitly restores that write.
			trigger := `CREATE OR REPLACE FUNCTION app.test_release_ack_failure() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.` + kind + `_done AND NOT OLD.` + kind + `_done THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='fixture_ack_unavailable'; END IF; RETURN NEW; END $$;
    CREATE TRIGGER test_release_ack_failure BEFORE UPDATE ON app.login_releases
     FOR EACH ROW EXECUTE FUNCTION app.test_release_ack_failure();`
			if _, err := admin.Exec(f.ctx, trigger); err != nil {
				t.Fatal(err)
			}
			if done, err := f.repo.FinalizeDeletion(f.ctx, work); err == nil || done {
				t.Fatal("ack failure ignored", done, err)
			}
			otherEmail, otherHandle := email, handle+"_next"
			if kind == "handle" {
				otherEmail = "new_" + email
				otherHandle = handle
			}
			replacement := releasePayload(t, f, otherEmail, otherHandle, 1)
			if err := f.store.Engine().Start(f.ctx, replacement); err != nil {
				t.Fatal(err)
			}
			f.pump(t, f.store.Engine(), otherEmail)
			activateReleaseFixtureOwner(t, f, replacement.Owner)
			if _, err := admin.Exec(f.ctx, `DROP TRIGGER test_release_ack_failure ON app.login_releases; DROP FUNCTION app.test_release_ack_failure()`); err != nil {
				t.Fatal(err)
			}
			// A new repository instance resumes from persisted receipts and ciphertext.
			fresh, err := postgresRepositoryForRelease(t)
			if err != nil {
				t.Fatal(err)
			}
			if done, err := fresh.FinalizeDeletion(f.ctx, work); err != nil || !done {
				t.Fatal("retry failed", done, err)
			}
			if credential, err := fresh.CredentialByEmail(f.ctx, otherEmail); err != nil || credential.User.ID != replacement.Owner {
				t.Fatal("late cleanup removed replacement email", err)
			}
			if card, err := fresh.LookupHandle(f.ctx, otherHandle); err != nil || card.ID != replacement.Owner {
				t.Fatal("late cleanup removed replacement handle", err)
			}
			if _, err := admin.Exec(f.ctx, `UPDATE app.login_releases SET email_done=false WHERE workflow_id=$1`, work.Command.WorkflowID); err == nil {
				t.Fatal("completed release could be reopened")
			}
		})
	}

	t.Run("completed release resumes after anonymization failure", func(t *testing.T) {
		email := releasePrincipal(t, f, "email", "release_resume", 1)
		handle := releasePrincipal(t, f, "handle", "release_resume", 1)
		p := releasePayload(t, f, email, handle, 0)
		work, _, admin, _ := releaseAccount(t, f, p)
		releaseReceipts(t, f, work, "")
		releaseJournal(t, f, admin, work)
		if _, err := admin.Exec(f.ctx, `CREATE FUNCTION app.test_purge_failure() RETURNS trigger LANGUAGE plpgsql AS $$
   BEGIN IF NEW.state='DELETED' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='fixture_purge_unavailable'; END IF; RETURN NEW; END $$;
   CREATE TRIGGER test_purge_failure BEFORE UPDATE OF state ON app.users FOR EACH ROW EXECUTE FUNCTION app.test_purge_failure()`); err != nil {
			t.Fatal(err)
		}
		if done, err := f.repo.FinalizeDeletion(f.ctx, work); err == nil || done {
			t.Fatal("purge failure ignored", done, err)
		}
		var erased bool
		if err := admin.QueryRow(f.ctx, `SELECT completed_at IS NOT NULL AND sealed_payload IS NULL AND payload_key_id IS NULL FROM app.login_releases WHERE workflow_id=$1`, work.Command.WorkflowID).Scan(&erased); err != nil || !erased {
			t.Fatal("release not complete before failed purge", err)
		}
		if _, err := admin.Exec(f.ctx, `DROP TRIGGER test_purge_failure ON app.users; DROP FUNCTION app.test_purge_failure()`); err != nil {
			t.Fatal(err)
		}
		fresh, err := postgresRepositoryForRelease(t)
		if err != nil {
			t.Fatal(err)
		}
		if done, err := fresh.FinalizeDeletion(f.ctx, work); err != nil || !done {
			t.Fatal("completed release could not resume without ciphertext", done, err)
		}
	})
	t.Run("expired lease and foreign receipt fail closed", func(t *testing.T) {
		email := releasePrincipal(t, f, "email", "release_lease", 1)
		handle := releasePrincipal(t, f, "handle", "release_lease", 0)
		p := releasePayload(t, f, email, handle, 0)
		work, _, admin, _ := releaseAccount(t, f, p)
		releaseReceipts(t, f, work, "")
		releaseJournal(t, f, admin, work)
		stale := work
		stale.Command.OwnerID = uuid.NewString()
		if err := f.repo.RecordDeletionReceipt(f.ctx, stale, wire.DeleteReceipt{WorkflowID: work.Command.WorkflowID, OwnerID: work.Command.OwnerID, Generation: work.Command.Generation, RecoveryEpoch: work.Command.RecoveryEpoch, Participant: "media", Fenced: true, Complete: true}); err == nil {
			t.Fatal("foreign receipt accepted")
		}
		if _, err := admin.Exec(f.ctx, `UPDATE app.account_deletions SET lease_until=now()-interval '1 second' WHERE id=$1`, work.Command.WorkflowID); err != nil {
			t.Fatal(err)
		}
		if done, err := f.repo.FinalizeDeletion(f.ctx, work); err == nil || done {
			t.Fatal("expired lease released names", done, err)
		}
		work = releaseClaim(t, f, work.Command.WorkflowID)
		if done, err := f.repo.FinalizeDeletion(f.ctx, work); err != nil || !done {
			t.Fatal("new lease failed", done, err)
		}
	})

	t.Run("prepare independent healthy-shard deletion", func(t *testing.T) {
		email := releasePrincipal(t, f, "email", "release_paused", 1)
		handle := releasePrincipal(t, f, "handle", "release_paused", 1)
		p := releasePayload(t, f, email, handle, 1)
		work, _, admin, _ := releaseAccount(t, f, p)
		releaseReceipts(t, f, work, "")
		releaseJournal(t, f, admin, work)
		if err := f.repo.RetryDeletion(f.ctx, work); err != nil {
			t.Fatal(err)
		}
		if _, err := admin.Exec(f.ctx, `UPDATE app.account_deletions SET available_at=now() WHERE id=$1`, work.Command.WorkflowID); err != nil {
			t.Fatal(err)
		}
	})
}

func postgresRepositoryForRelease(t *testing.T) (*postgres.RoutedRepository, error) {
	t.Helper()
	_, router := identityRouter(t, testkit.SQLShards(t, "mp_identity_registration"))
	return postgres.NewRoutedRepository(router, routingKeys())
}

func activateReleaseFixtureOwner(t *testing.T, f registrationFixture, owner string) {
	t.Helper()
	bucket, _ := shards.OwnerBucket(owner)
	if _, err := f.admins[f.node(bucket)].Exec(f.ctx, `UPDATE app.users SET state='ACTIVE',email_verified_at=now(),provisioned_at=now() WHERE id=$1`, owner); err != nil {
		t.Fatal(err)
	}
}

// The harness has paused primary A before starting this test. All command and
// principal buckets belong to B; constructing the repository never probes A.
func TestRoutedAccountDeletionWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_registration")
	catalog, router := identityRouter(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	repo, err := postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	f := registrationFixture{ctx: ctx, catalog: catalog, repo: repo}
	email := releasePrincipal(t, f, "email", "release_paused", 1)
	credential, err := repo.CredentialByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	var work deletion.Work
	started := time.Now()
	for range shards.BucketCount/64 + 2 {
		work, err = repo.ClaimDeletion(ctx)
		if err == nil {
			break
		}
		if !errors.Is(err, deletion.ErrEmpty) && fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
	}
	if err != nil || work.Command.OwnerID != credential.User.ID {
		t.Fatal("healthy owner deletion not claimed", err)
	}
	if done, err := repo.FinalizeDeletion(ctx, work); err != nil || !done {
		t.Fatal("healthy owner deletion blocked by unrelated outage", done, err)
	}
	if _, err := repo.CredentialByEmail(ctx, email); fault.Code(err) != "resource_not_found" {
		t.Fatal("deleted email retained", err)
	}
	t.Logf("Healthy primary B completed owner and login cleanup in %s while primary A was physically paused", time.Since(started))
}
