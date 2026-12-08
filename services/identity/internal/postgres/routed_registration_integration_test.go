//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/identity/internal/bootstrap"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/identity/migrations"
	"memoryplanet/platform/database"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type registrationFixture struct {
	ctx     context.Context
	store   *postgres.RegistrationStore
	repo    *postgres.RoutedRepository
	admins  []*pgx.Conn
	locals  []*postgres.Store
	catalog *shards.Catalog
	router  *shards.Router
	epoch   string
	hash    string
}

func registrationDatabase(t *testing.T) registrationFixture {
	t.Helper()
	return registrationDatabaseFor(t, "mp_identity_registration")
}

func registrationDatabaseFor(t *testing.T, databaseName string) registrationFixture {
	t.Helper()
	return registrationDatabaseWithPoolSize(t, databaseName, 1)
}

func registrationDatabaseWithPoolSize(t *testing.T, databaseName string, connections int32) registrationFixture {
	t.Helper()
	fixture := testkit.SQLShards(t, databaseName)
	catalog, router := identityRouterWithPoolSize(t, fixture, connections)
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	t.Cleanup(cancel)
	out := registrationFixture{ctx: ctx, catalog: catalog, router: router, epoch: fixture.Epoch}
	for _, node := range fixture.Nodes {
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		if err := shards.Initialize(ctx, node.MigrationDSN, catalog, node.ID); err != nil {
			t.Fatal(err)
		}
		if err := migrations.Apply(ctx, node.MigrationDSN); err != nil {
			t.Fatal(err)
		}
		pool, err := database.Open(ctx, node.RuntimeDSN, "registration-test", 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		out.locals = append(out.locals, &postgres.Store{Pool: pool, Epoch: fixture.Epoch})
		admin, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal("fixture operator unavailable")
		}
		t.Cleanup(func() { _ = admin.Close(context.Background()) })
		out.admins = append(out.admins, admin)
	}
	genesisNodes := []bootstrap.Node{}
	for _, node := range fixture.Nodes {
		genesisNodes = append(genesisNodes, bootstrap.Node{ID: node.ID, DSN: node.MigrationDSN})
	}
	if _, err := bootstrap.Genesis(ctx, catalog, genesisNodes); err != nil {
		t.Fatal("verified identity genesis", err)
	}
	var err error
	out.store, err = postgres.NewRegistrationStore(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	out.repo, err = postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	out.hash, err = identity.HashPassword(routedPassword)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (f registrationFixture) node(bucket int) int {
	route, _ := f.catalog.Bucket(bucket)
	if route.ShardID == "shard-b" {
		return 1
	}
	return 0
}
func (f registrationFixture) emailAdmin(t *testing.T, email string) *pgx.Conn {
	t.Helper()
	bucket, err := registration.PrincipalBucket("email", email)
	if err != nil {
		t.Fatal(err)
	}
	return f.admins[f.node(bucket)]
}

func (f registrationFixture) payload(t *testing.T, email, handle string) registration.Payload {
	t.Helper()
	token, digest, err := security.Token()
	if err != nil {
		t.Fatal(err)
	}
	plain, _ := json.Marshal(map[string]string{"body": "Verify: http://localhost/verify#token=" + token + "\n"})
	sealed, err := routingKeys().Seal(plain, "memory-planet/mail/v1")
	if err != nil {
		t.Fatal(err)
	}
	owner := uuid.NewString()
	return registration.Payload{Owner: owner, Registration: identity.Registration{ID: owner, Email: email, Handle: handle, DisplayName: "Sharded registration", Locale: "ru"}, PasswordHash: f.hash,
		Challenge: identity.EmailChallenge{TokenHash: digest, EncryptedMail: sealed, KeyID: "test", Purpose: identity.VerifyPurpose, ExpiresAt: time.Now().Add(time.Hour)}}
}

func (f registrationFixture) pump(t *testing.T, engine registration.Engine, email string) {
	t.Helper()
	admin := f.emailAdmin(t, email)
	for range 2 * (shards.BucketCount/64 + 2) {
		_, err := engine.Once(f.ctx)
		if err != nil {
			t.Fatal("registration step", err)
		}
		var pending int
		if err := admin.QueryRow(f.ctx, `SELECT count(*) FROM app.registration_workflows WHERE email=$1 AND NOT completed`, email).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			return
		}
	}
	t.Fatal("registration not processed within a complete scheduling cycle")
}

func (f registrationFixture) claim(t *testing.T) registration.Work {
	t.Helper()
	for range shards.BucketCount/64 + 2 {
		work, err := f.store.Claim(f.ctx)
		if errors.Is(err, registration.ErrIdle) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		return work
	}
	t.Fatal("registration claim missing")
	return registration.Work{}
}

func (f registrationFixture) retryNow(t *testing.T, email string) {
	t.Helper()
	if _, err := f.emailAdmin(t, email).Exec(f.ctx, `UPDATE app.registration_workflows SET available_at=now() WHERE email=$1 AND NOT completed`, email); err != nil {
		t.Fatal(err)
	}
}

func TestRoutedRegistration(t *testing.T) {
	f := registrationDatabase(t)
	engine := f.store.Engine()
	t.Run("actual service registration verification and login", func(t *testing.T) {
		auth, err := identity.NewService(f.repo, routingKeys(), routingKeys(), "http://localhost:8080")
		if err != nil {
			t.Fatal(err)
		}
		email := "service_signup@example.test"
		input := identity.Registration{Email: email, Handle: "service_signup", DisplayName: "Public service registration", Password: routedPassword, Locale: "ru"}
		if err := auth.Register(f.ctx, input); err != nil {
			t.Fatal(err)
		}
		if _, err := f.repo.CredentialByEmail(f.ctx, email); fault.Code(err) != "resource_not_found" {
			t.Fatal("uncommitted registration visible", err)
		}
		f.pump(t, engine, email)
		credential, err := f.repo.CredentialByEmail(f.ctx, email)
		if err != nil {
			t.Fatal(err)
		}
		bucket, _ := shards.OwnerBucket(credential.User.ID)
		node := f.node(bucket)
		token := latestRoutedMailToken(t, f.ctx, f.locals[node], credential.User.ID)
		if err := auth.Verify(f.ctx, token, routedPassword); err != nil {
			t.Fatal("owner-bound verification", err)
		}
		// Participant services are outside this focused fixture; only their
		// acknowledged provisioned_at fact is supplied for the login check.
		if _, err := f.admins[node].Exec(f.ctx, `UPDATE app.users SET provisioned_at=now() WHERE id=$1`, credential.User.ID); err != nil {
			t.Fatal(err)
		}
		login, err := auth.Login(f.ctx, email, routedPassword)
		if err != nil {
			t.Fatal(err)
		}
		if session, _, err := auth.Authenticate(f.ctx, login.Token); err != nil || session.User.ID != credential.User.ID {
			t.Fatal("full routed auth repository", err)
		}
		if profile, err := f.repo.LookupHandle(f.ctx, input.Handle); err != nil || profile.ID != credential.User.ID {
			t.Fatal("handle directory", profile.ID, err)
		}
		if err := auth.Register(f.ctx, input); err != nil {
			t.Fatal("duplicate public registration", err)
		}
		var users, jobs int
		if err := f.admins[node].QueryRow(f.ctx, `SELECT (SELECT count(*) FROM app.users WHERE id=$1),(SELECT count(*) FROM app.jobs WHERE owner_id=$1 AND kind='MAIL')`, credential.User.ID).Scan(&users, &jobs); err != nil || users != 1 || jobs != 1 {
			t.Fatal("duplicate registration effects", users, jobs, err)
		}
	})

	t.Run("conflict cancellation and late worker", func(t *testing.T) {
		first := f.payload(t, "first_signup@example.test", "shared_signup")
		if err := engine.Start(f.ctx, first); err != nil {
			t.Fatal(err)
		}
		f.pump(t, engine, first.Registration.Email)
		second := f.payload(t, "second_signup@example.test", "shared_signup")
		if err := engine.Start(f.ctx, second); err != nil {
			t.Fatal(err)
		}
		stale := f.claim(t)
		if stale.Email != second.Registration.Email {
			t.Fatal("unexpected pending workflow")
		}
		if err := f.store.Retry(f.ctx, stale); err != nil {
			t.Fatal(err)
		}
		f.retryNow(t, stale.Email)
		f.pump(t, engine, second.Registration.Email)
		var count int
		ownerBucket, _ := shards.OwnerBucket(second.Owner)
		if err := f.admins[f.node(ownerBucket)].QueryRow(f.ctx, `SELECT count(*) FROM app.users WHERE id=$1`, second.Owner).Scan(&count); err != nil || count != 0 {
			t.Fatal("rejected account published", count, err)
		}
		// Make the handle free after the abort. A late old worker must still be
		// rejected by its participant marker, not merely by the unique index.
		handleBucket, _ := registration.PrincipalBucket("handle", second.Registration.Handle)
		if _, err := f.admins[f.node(handleBucket)].Exec(f.ctx, `DELETE FROM app.login_directory WHERE kind='handle' AND login=$1`, second.Registration.Handle); err != nil {
			t.Fatal(err)
		}
		if reserved, err := f.store.ReserveHandle(f.ctx, stale); err != nil || reserved {
			t.Fatal("aborted late worker recreated handle", reserved, err)
		}
		if err := f.store.StageOwner(f.ctx, stale); !errors.Is(err, registration.ErrDecision) {
			t.Fatal("aborted late worker staged owner", err)
		}
		third := f.payload(t, second.Registration.Email, "retry_signup")
		if err := engine.Start(f.ctx, third); err != nil {
			t.Fatal(err)
		}
		f.pump(t, engine, third.Registration.Email)
		if credential, err := f.repo.CredentialByEmail(f.ctx, third.Registration.Email); err != nil || credential.User.ID != third.Owner {
			t.Fatal("aborted email not reusable", credential.User.ID, err)
		}
		if _, err := f.store.Decide(f.ctx, stale, registration.Commit); err == nil {
			t.Fatal("old lease changed terminal decision")
		}
		var retained int
		if err := f.emailAdmin(t, stale.Email).QueryRow(f.ctx, `SELECT count(*) FROM app.registration_workflows WHERE id=$1 AND completed AND decision='ABORT' AND email IS NULL AND sealed_payload IS NULL`, stale.Binding.ID).Scan(&retained); err != nil || retained != 1 {
			t.Fatal("abort evidence/PII cleanup", retained, err)
		}
	})

	t.Run("uncertain decision and participant acknowledgments", func(t *testing.T) {
		payload := f.payload(t, "lost_ack_signup@example.test", "lost_ack_signup")
		if err := engine.Start(f.ctx, payload); err != nil {
			t.Fatal(err)
		}
		faults := &registrationFaults{Repository: f.store, loseDecision: true}
		interrupted := engine
		interrupted.Repository = faults
		for range shards.BucketCount/64 + 2 {
			worked, err := interrupted.Once(f.ctx)
			if !worked {
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err == nil {
				t.Fatal("decision acknowledgment fault not observed")
			}
			break
		}
		var decision string
		if err := f.emailAdmin(t, payload.Registration.Email).QueryRow(f.ctx, `SELECT decision FROM app.registration_workflows WHERE email=$1`, payload.Registration.Email).Scan(&decision); err != nil || decision != registration.Commit {
			t.Fatal("durable commit decision missing", decision, err)
		}
		f.retryNow(t, payload.Registration.Email)
		faults.loseOwner = true
		for range shards.BucketCount/64 + 2 {
			worked, err := interrupted.Once(f.ctx)
			if !worked {
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err == nil {
				t.Fatal("owner acknowledgment fault not observed")
			}
			break
		}
		f.retryNow(t, payload.Registration.Email)
		faults.loseFinish = true
		for range shards.BucketCount/64 + 2 {
			worked, err := interrupted.Once(f.ctx)
			if !worked {
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err == nil {
				t.Fatal("finish acknowledgment fault not observed")
			}
			break
		}
		credential, err := f.repo.CredentialByEmail(f.ctx, payload.Registration.Email)
		if err != nil || credential.User.ID != payload.Owner {
			t.Fatal("lost acknowledgment recovery", err)
		}
		bucket, _ := shards.OwnerBucket(payload.Owner)
		var users, mails, receipts int
		if err := f.admins[f.node(bucket)].QueryRow(f.ctx, `SELECT (SELECT count(*) FROM app.users WHERE id=$1),
 (SELECT count(*) FROM app.jobs WHERE owner_id=$1 AND kind='MAIL'),(SELECT count(*) FROM app.account_registration_receipts WHERE owner_id=$1)`, payload.Owner).Scan(&users, &mails, &receipts); err != nil || users != 1 || mails != 1 || receipts != 1 {
			t.Fatal("replay duplicated publication", users, mails, receipts, err)
		}
		bad := faults.proof
		bad.Decision = registration.Abort
		if err := f.store.ApplyHandle(f.ctx, faults.work, bad); !errors.Is(err, registration.ErrDecision) {
			t.Fatal("forged decision proof accepted", err)
		}
		if _, err := f.emailAdmin(t, payload.Registration.Email).Exec(f.ctx, `UPDATE app.registration_workflows SET decision='ABORT' WHERE id=$1`, faults.work.Binding.ID); err == nil {
			t.Fatal("database allowed decision reversal")
		}
	})
	t.Run("staged state survives a new worker", func(t *testing.T) {
		payload := f.payload(t, "restart_signup@example.test", "restart_signup")
		if err := engine.Start(f.ctx, payload); err != nil {
			t.Fatal(err)
		}
		old := f.claim(t)
		if owned, err := f.store.ReserveHandle(f.ctx, old); err != nil || !owned {
			t.Fatal(owned, err)
		}
		if err := f.store.StageOwner(f.ctx, old); err != nil {
			t.Fatal(err)
		}
		bucket, _ := shards.OwnerBucket(payload.Owner)
		var count int
		if err := f.admins[f.node(bucket)].QueryRow(f.ctx, `SELECT count(*) FROM app.users WHERE id=$1`, payload.Owner).Scan(&count); err != nil || count != 0 {
			t.Fatal("staging published account before commit", count, err)
		}
		if _, err := f.emailAdmin(t, payload.Registration.Email).Exec(f.ctx, `UPDATE app.registration_workflows SET lease_until=now()-interval '1 second' WHERE id=$1`, old.Binding.ID); err != nil {
			t.Fatal(err)
		}
		fixture := testkit.SQLShards(t, "mp_identity_registration")
		_, freshRouter := identityRouter(t, fixture)
		freshStore, err := postgres.NewRegistrationStore(freshRouter, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		f.pump(t, freshStore.Engine(), payload.Registration.Email)
		if _, err := f.store.Decide(f.ctx, old, registration.Abort); err == nil {
			t.Fatal("expired worker changed finished decision")
		}
		if credential, err := f.repo.CredentialByEmail(f.ctx, payload.Registration.Email); err != nil || credential.User.ID != payload.Owner {
			t.Fatal("new worker did not resume staged registration", err)
		}
	})

	t.Run("independent callers racing for the same email", func(t *testing.T) {
		fixture := testkit.SQLShards(t, "mp_identity_registration")
		_, otherRouter := identityRouter(t, fixture)
		otherStore, err := postgres.NewRegistrationStore(otherRouter, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		engines := []registration.Engine{engine, otherStore.Engine()}
		payloads := []registration.Payload{}
		for i := range 6 {
			payloads = append(payloads, f.payload(t, "racing_email@example.test", fmt.Sprintf("racing_email_%d", i)))
		}
		var group sync.WaitGroup
		failures := make(chan error, len(payloads))
		for i, payload := range payloads {
			group.Go(func() {
				var err error
				for attempt := range 20 {
					err = engines[i%2].Start(f.ctx, payload)
					if err == nil {
						break
					}
					if fault.Code(err) != "dependency_unavailable" {
						break
					}
					time.Sleep(time.Duration(attempt+1) * time.Millisecond)
				}
				failures <- err
			})
		}
		group.Wait()
		close(failures)
		for err := range failures {
			if err != nil {
				t.Fatal("concurrent registration call", err)
			}
		}
		f.pump(t, engine, "racing_email@example.test")
		owners := []string{}
		for _, p := range payloads {
			owners = append(owners, p.Owner)
		}
		users, commands := 0, 0
		for _, node := range f.admins {
			var u, c int
			if err := node.QueryRow(f.ctx, `SELECT (SELECT count(*) FROM app.users WHERE id=ANY($1::uuid[])),
  (SELECT count(*) FROM app.registration_workflows WHERE owner_id=ANY($1::uuid[]))`, owners).Scan(&u, &c); err != nil {
				t.Fatal(err)
			}
			users += u
			commands += c
		}
		if users != 1 || commands != 1 {
			t.Fatal("concurrent email created multiple owners", users, commands)
		}
	})

	t.Run("independent workers racing for the same handle", func(t *testing.T) {
		fixture := testkit.SQLShards(t, "mp_identity_registration")
		_, otherRouter := identityRouter(t, fixture)
		otherStore, err := postgres.NewRegistrationStore(otherRouter, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		engines := []registration.Engine{engine, otherStore.Engine()}
		payloads := []registration.Payload{}
		for i := range 4 {
			payload := f.payload(t, fmt.Sprintf("racing_handle_%d@example.test", i), "racing_handle")
			if err := engine.Start(f.ctx, payload); err != nil {
				t.Fatal(err)
			}
			payloads = append(payloads, payload)
		}
		var group sync.WaitGroup
		failures := make(chan error, 2)
		for _, runner := range engines {
			group.Go(func() {
				for range 2 * (shards.BucketCount/64 + 2) {
					_, err := runner.Once(f.ctx)
					if err != nil && fault.Code(err) != "dependency_unavailable" && !errors.Is(err, registration.ErrLease) {
						failures <- err
						return
					}
				}
				failures <- nil
			})
		}
		group.Wait()
		close(failures)
		for err := range failures {
			if err != nil {
				t.Fatal("concurrent worker", err)
			}
		}
		for _, payload := range payloads {
			f.retryNow(t, payload.Registration.Email)
			f.pump(t, engine, payload.Registration.Email)
		}
		owners := []string{}
		for _, p := range payloads {
			owners = append(owners, p.Owner)
		}
		users, commits, aborts := 0, 0, 0
		for _, node := range f.admins {
			var u, c, a int
			if err := node.QueryRow(f.ctx, `SELECT (SELECT count(*) FROM app.users WHERE id=ANY($1::uuid[])),
 (SELECT count(*) FROM app.registration_workflows WHERE owner_id=ANY($1::uuid[]) AND decision='COMMIT' AND completed),
 (SELECT count(*) FROM app.registration_workflows WHERE owner_id=ANY($1::uuid[]) AND decision='ABORT' AND completed)`, owners).Scan(&u, &c, &a); err != nil {
				t.Fatal(err)
			}
			users += u
			commits += c
			aborts += a
		}
		if users != 1 || commits != 1 || aborts != 3 {
			t.Fatal("handle race did not select one owner", users, commits, aborts)
		}
	})

	for _, node := range f.admins {
		for _, kind := range []string{"email", "handle"} {
			for i := range 20 {
				login := fmt.Sprintf("hash_%d", i)
				if kind == "email" {
					login += "@example.test"
				}
				expected, _ := registration.PrincipalBucket(kind, login)
				var actual int
				if err := node.QueryRow(f.ctx, `SELECT runtime.principal_bucket($1,$2)`, kind, login).Scan(&actual); err != nil || actual != expected {
					t.Fatal("principal hash differs between Go and SQL", expected, actual, err)
				}
			}
		}
	}
	t.Log("Real two-primary registration: full routed service auth, unique login decisions, abort fences, late worker, reusable email, uncertain SQL acknowledgments, one mail/account receipt and matching principal hashes")
}

type registrationFaults struct {
	registration.Repository
	loseDecision, loseOwner, loseFinish bool
	work                                registration.Work
	proof                               registration.Proof
}

func (f *registrationFaults) Decide(ctx context.Context, w registration.Work, d string) (registration.Work, error) {
	out, err := f.Repository.Decide(ctx, w, d)
	if err == nil && f.loseDecision {
		f.loseDecision = false
		return registration.Work{}, errors.New("fixture lost decision commit acknowledgment")
	}
	return out, err
}
func (f *registrationFaults) PublishOwner(ctx context.Context, w registration.Work, p registration.Payload, proof registration.Proof) error {
	err := f.Repository.PublishOwner(ctx, w, p, proof)
	f.work, f.proof = w, proof
	if err == nil && f.loseOwner {
		f.loseOwner = false
		return errors.New("fixture lost owner commit acknowledgment")
	}
	return err
}
func (f *registrationFaults) Finish(ctx context.Context, w registration.Work, proof registration.Proof) error {
	err := f.Repository.Finish(ctx, w, proof)
	if err == nil && f.loseFinish {
		f.loseFinish = false
		return errors.New("fixture lost finish commit acknowledgment")
	}
	return err
}

func TestRoutedRegistrationWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_registration")
	catalog, router := identityRouter(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	store, err := postgres.NewRegistrationStore(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	engine := store.Engine()
	email, handle := "", ""
	for i := 0; email == "" || handle == ""; i++ {
		candidate := fmt.Sprintf("healthy_queue_%d", i)
		if bucket, _ := registration.PrincipalBucket("email", candidate+"@example.test"); bucket >= 2048 && email == "" {
			email = candidate + "@example.test"
		}
		if bucket, _ := registration.PrincipalBucket("handle", candidate); bucket >= 2048 && handle == "" {
			handle = candidate
		}
	}
	owner := ""
	for owner == "" {
		candidate := uuid.NewString()
		bucket, _ := shards.OwnerBucket(candidate)
		if bucket >= 2048 {
			owner = candidate
		}
	}
	hash, err := identity.HashPassword(routedPassword)
	if err != nil {
		t.Fatal(err)
	}
	payload := registration.Payload{Owner: owner, Registration: identity.Registration{ID: owner, Email: email, Handle: handle, DisplayName: "Healthy shard queue", Locale: "ru"}, PasswordHash: hash,
		Challenge: identity.EmailChallenge{TokenHash: security.Hash(uuid.NewString()), EncryptedMail: []byte("synthetic queue fixture"), KeyID: "test", Purpose: identity.VerifyPurpose, ExpiresAt: time.Now().Add(time.Hour)}}
	if err := engine.Start(ctx, payload); err != nil {
		t.Fatal("healthy queue start depended on paused primary", err)
	}
	completed := false
	started := time.Now()
	for range shards.BucketCount/64 + 2 {
		worked, err := engine.Once(ctx)
		if err != nil && fault.Code(err) != "dependency_unavailable" {
			t.Fatal("queue scan", err)
		}
		if worked && err == nil {
			completed = true
			break
		}
	}
	if !completed || time.Since(started) > 18*time.Second {
		t.Fatal("paused shard delayed healthy registration", time.Since(started))
	}
	repo, err := postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	credential, err := repo.CredentialByEmail(ctx, email)
	if err != nil || credential.User.ID != owner {
		t.Fatal("healthy registration not published", err)
	}
	bucket, _ := registration.PrincipalBucket("email", email)
	placement, _ := catalog.Bucket(bucket)
	t.Logf("Healthy %s registration completed in %s while the unrelated primary was physically paused", placement.ShardID, time.Since(started))
}
