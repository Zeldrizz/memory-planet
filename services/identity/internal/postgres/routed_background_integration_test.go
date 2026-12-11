//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	admin "memoryplanet/contracts/administration"
	command "memoryplanet/contracts/command"
	identitywire "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/provisioning"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type backgroundParticipant func(context.Context, identitywire.ProvisionCommand) error

func (p backgroundParticipant) Provision(ctx context.Context, c identitywire.ProvisionCommand) error {
	return p(ctx, c)
}

func backgroundJob(t *testing.T, f registrationFixture, repo *postgres.RoutedRepository, kind string) jobs.Job {
	t.Helper()
	for range shards.BucketCount/64 + 2 {
		next, err := repo.Claim(f.ctx, []string{kind}, "identity-fixture")
		if err != nil {
			t.Fatal(err)
		}
		if next != nil {
			return *next
		}
	}
	t.Fatal("job missing after a complete bucket scan", kind)
	return jobs.Job{}
}
func noBackgroundMail(t *testing.T, f registrationFixture) {
	t.Helper()
	for range shards.BucketCount/64 + 2 {
		next, err := f.repo.Claim(f.ctx, []string{"MAIL"}, "identity-fixture")
		if err != nil || next != nil {
			t.Fatal("mail released before provisioning", err)
		}
	}
}
func backgroundOwner(t *testing.T, f registrationFixture, email, handle string, node int) string {
	t.Helper()
	p := releasePayload(t, f, email, handle, node)
	if err := f.store.Engine().Start(f.ctx, p); err != nil {
		t.Fatal(err)
	}
	f.pump(t, f.store.Engine(), email)
	return p.Owner
}

func TestIdentityOwnedBackground(t *testing.T) {
	f := registrationDatabaseFor(t, "mp_identity_background")
	email := releasePrincipal(t, f, "email", "background_owner", 1)
	handle := releasePrincipal(t, f, "handle", "background_owner", 1)
	owner := backgroundOwner(t, f, email, handle, 0)
	db := f.admins[0]

	t.Run("provisioning retry resumes confirmed participant before enabling mail", func(t *testing.T) {
		noBackgroundMail(t, f)
		memoriesCalls, mediaCalls := 0, 0
		failMedia := true
		participant := func(name string) backgroundParticipant {
			return func(ctx context.Context, c identitywire.ProvisionCommand) error {
				// Each router has one connection per physical shard. This read would
				// block if the coordinator retained a SQL transaction across the call.
				status, err := f.repo.AccountStatus(ctx, c.OwnerID)
				if err != nil || status.Generation != c.Generation || c.OwnerID != owner || c.RecoveryEpoch != f.epoch {
					t.Fatal("invalid provisioning binding", err)
				}
				if name == "memories" {
					memoriesCalls++
					return nil
				}
				mediaCalls++
				if failMedia {
					return errors.New("fixture media unavailable")
				}
				return nil
			}
		}
		run := func(repo *postgres.RoutedRepository) error {
			coordinator := provisioning.Coordinator{Repository: repo, Memories: participant("memories"), Media: participant("media")}
			for range shards.BucketCount/64 + 2 {
				worked, err := coordinator.Once(f.ctx)
				if worked || err != nil {
					return err
				}
			}
			t.Fatal("provisioning not found")
			return nil
		}
		if err := run(f.repo); err == nil {
			t.Fatal("participant failure ignored")
		}
		var preserved bool
		if err := db.QueryRow(f.ctx, `SELECT memories_done AND NOT media_done AND state='PENDING' AND lease_token IS NULL FROM app.account_provisioning WHERE owner_id=$1`, owner).Scan(&preserved); err != nil || !preserved {
			t.Fatal("completed step lost", err)
		}
		noBackgroundMail(t, f)
		if _, err := db.Exec(f.ctx, `UPDATE app.account_provisioning SET available_at=now() WHERE owner_id=$1`, owner); err != nil {
			t.Fatal(err)
		}
		_, router := identityRouter(t, testkit.SQLShards(t, "mp_identity_background"))
		fresh, err := postgres.NewRoutedRepository(router, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		failMedia = false
		if err := run(fresh); err != nil {
			t.Fatal(err)
		}
		if memoriesCalls != 1 || mediaCalls != 2 {
			t.Fatal("completed participant was repeated", memoriesCalls, mediaCalls)
		}
	})

	t.Run("mail lease retry and same-database owner isolation", func(t *testing.T) {
		job := backgroundJob(t, f, f.repo, "MAIL")
		if job.OwnerID != owner || job.Kind != "MAIL" || len(job.SensitivePayload) == 0 || job.Attempt != 1 {
			t.Fatal("invalid claimed mail metadata")
		}
		foreign := job
		for {
			foreign.OwnerID = uuid.NewString()
			b, _ := shards.OwnerBucket(foreign.OwnerID)
			if f.node(b) == 0 {
				break
			}
		}
		if err := f.repo.Finish(f.ctx, foreign, "SUCCEEDED"); err == nil {
			t.Fatal("foreign owner completed the job")
		}
		wrongType := job
		wrongType.AggregateType = "privacy_intent"
		if err := f.repo.Finish(f.ctx, wrongType, "SUCCEEDED"); err == nil {
			t.Fatal("changed aggregate type accepted")
		}
		wrongKind := job
		wrongKind.Kind = "PRIVACY_JOURNAL"
		if raw, err := f.repo.JournalEnvelope(f.ctx, wrongKind); err == nil || raw != nil {
			t.Fatal("wrong kind disclosed data", err)
		}
		if alive, err := f.repo.Heartbeat(f.ctx, job); err != nil || !alive {
			t.Fatal("valid heartbeat", err)
		}
		if err := f.repo.Fail(f.ctx, job, "dependency_unavailable", false, 0); err != nil {
			t.Fatal(err)
		}
		next := backgroundJob(t, f, f.repo, "MAIL")
		if next.ID != job.ID || next.LeaseToken == job.LeaseToken || next.Attempt != 2 {
			t.Fatal("retry lease not replaced")
		}
		if err := f.repo.Finish(f.ctx, job, "SUCCEEDED"); err == nil {
			t.Fatal("late worker completed newer lease")
		}
		if err := f.repo.Finish(f.ctx, next, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		var erased bool
		if err := db.QueryRow(f.ctx, `SELECT state='SUCCEEDED' AND sensitive_payload_encrypted IS NULL AND sensitive_payload_key_id IS NULL FROM app.jobs WHERE id=$1`, job.ID).Scan(&erased); err != nil || !erased {
			t.Fatal("finished mail retained sensitive body", err)
		}
		var attempts int
		if err := db.QueryRow(f.ctx, `SELECT count(*) FROM app.job_attempts WHERE job_id=$1 AND finished_at IS NOT NULL`, job.ID).Scan(&attempts); err != nil || attempts != 2 {
			t.Fatal("attempt receipts", attempts, err)
		}
	})

	t.Run("expired final attempt commits without another job", func(t *testing.T) {
		id, lease := uuid.NewString(), uuid.NewString()
		if _, err := db.Exec(f.ctx, `INSERT INTO app.jobs(id,owner_id,kind,aggregate_type,aggregate_id,dedupe_key,state,attempt_count,max_attempts,lease_token,lease_until)
   VALUES($1::uuid,$2::uuid,'MAIL','account',$2::uuid,($1::uuid)::text,'RUNNING',1,1,$3,now()-interval '1 second')`, id, owner, lease); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(f.ctx, `INSERT INTO app.job_attempts(job_id,attempt_no,lease_token,worker_role) VALUES($1,1,$2,'expired-fixture')`, id, lease); err != nil {
			t.Fatal(err)
		}
		failed := false
		for range shards.BucketCount/64 + 2 {
			next, err := f.repo.Claim(f.ctx, []string{"MAIL"}, "expired-fixture")
			if err != nil || next != nil {
				t.Fatal("unexpected exhaustion claim", err)
			}
			if err := db.QueryRow(f.ctx, `SELECT state='FAILED' AND lease_token IS NULL AND lease_until IS NULL FROM app.jobs WHERE id=$1`, id).Scan(&failed); err != nil {
				t.Fatal(err)
			}
			if failed {
				break
			}
		}
		if !failed {
			t.Fatal("exhaustion did not persist")
		}
		var closed bool
		if err := db.QueryRow(f.ctx, `SELECT outcome='FAILED' AND error_code='lease_expired' AND finished_at IS NOT NULL FROM app.job_attempts WHERE job_id=$1`, id).Scan(&closed); err != nil || !closed {
			t.Fatal("expired attempt left open", err)
		}
	})

	t.Run("accepted quota and privacy work survive author session revocation", func(t *testing.T) {
		// Verification itself is covered in the registration suite. Provisioning in
		// this fixture has completed through the real persistent coordinator above.
		if _, err := db.Exec(f.ctx, `UPDATE app.users SET state='ACTIVE',email_verified_at=now() WHERE id=$1`, owner); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(f.ctx, `INSERT INTO app.account_administrators(user_id,principal) VALUES($1,'fixture')`, owner); err != nil {
			t.Fatal(err)
		}
		auth, err := identity.NewService(f.repo, routingKeys(), routingKeys(), "http://localhost:8080")
		if err != nil {
			t.Fatal(err)
		}
		login, err := auth.Login(f.ctx, email, routedPassword)
		if err != nil {
			t.Fatal(err)
		}
		session, _, err := auth.Authenticate(f.ctx, login.Token)
		if err != nil {
			t.Fatal(err)
		}
		quota := quotaCommand(owner, session.ID, "")
		quota.Action = "quota.default"
		quota.RouteScope = "PUT /api/v1/admin/storage-policy"
		admission, err := f.locals[0].AdmitAdmin(f.ctx, quota)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256([]byte("confirmed background fixture deletion"))
		result, err := f.repo.DeleteAccount(f.ctx, session, command.Metadata{Scope: "POST /api/v1/me/deletion", Key: uuid.NewString(), Hash: digest[:]}, session.User.Version, session.User.AuthVersion, routingKeys())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := auth.Authenticate(f.ctx, login.Token); fault.Code(err) != "authentication_required" {
			t.Fatal("session not revoked", err)
		}
		job := backgroundJob(t, f, f.repo, "ADMIN_QUOTA")
		if job.OwnerID != owner || job.AggregateID != admission.ID {
			t.Fatal("quota job not placed with author")
		}
		got, err := f.repo.AdminAdmissionFor(f.ctx, job.OwnerID, job.AggregateID)
		if err != nil || got.State != "ACCEPTED" {
			t.Fatal("accepted command lost with session", err)
		}
		previous, current := int64(1<<30), int64(2<<30)
		receipt := admin.Receipt{CommandID: admission.ID, BindingHash: admission.BindingHash, PreviousLimitBytes: &previous, LimitBytes: &current}
		if err := f.repo.AdminReceiptFor(f.ctx, owner, receipt); err != nil {
			t.Fatal(err)
		}
		if err := f.repo.Finish(f.ctx, job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		got, err = f.repo.AdminAdmissionFor(f.ctx, owner, admission.ID)
		if err != nil || got.State != "SUCCEEDED" {
			t.Fatal("quota receipt not durable", err)
		}

		journal := backgroundJob(t, f, f.repo, "PRIVACY_JOURNAL")
		if journal.OwnerID != owner || journal.Generation != 2 || journal.AggregateID != result.OperationID {
			t.Fatal("privacy job lost deletion binding")
		}
		raw, err := f.repo.JournalEnvelope(f.ctx, journal)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(f.ctx, `UPDATE app.runtime_control SET restore_required=true WHERE singleton`); err != nil {
			t.Fatal(err)
		}
		blocked, readErr := f.repo.JournalEnvelope(f.ctx, journal)
		if _, err := db.Exec(f.ctx, `UPDATE app.runtime_control SET restore_required=false WHERE singleton`); err != nil {
			t.Fatal(err)
		}
		if readErr == nil || blocked != nil {
			t.Fatal("private journal read crossed closed runtime", readErr)
		}
		var envelope privacy.Envelope
		if err := json.Unmarshal(raw, &envelope); err != nil {
			t.Fatal(err)
		}
		intent, err := privacysink.Decrypt(routingKeys(), envelope)
		if err != nil || intent.OwnerID != owner || intent.Generation != 2 {
			t.Fatal("invalid privacy envelope", err)
		}
		proof := privacy.Receipt{ID: intent.ID, Reference: privacy.HexHash(raw)}
		bad := proof
		bad.Reference = privacy.HexHash([]byte("wrong receipt"))
		if err := f.repo.AcknowledgePrivacy(f.ctx, journal, bad); err == nil {
			t.Fatal("wrong journal hash accepted")
		}
		// The actual journal's persistence/mTLS is checked by the separate general
		// integration fixture. Here acknowledge its exact bound receipt in SQL.
		if err := f.repo.AcknowledgePrivacy(f.ctx, journal, proof); err != nil {
			t.Fatal(err)
		}
		if err := f.repo.Finish(f.ctx, journal, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("prepare background work entirely on healthy primary", func(t *testing.T) {
		email := releasePrincipal(t, f, "email", "background_paused", 1)
		handle := releasePrincipal(t, f, "handle", "background_paused", 1)
		backgroundOwner(t, f, email, handle, 1)
	})
}

func TestIdentityBackgroundWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_background")
	catalog, router := identityRouter(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	repo, err := postgres.NewRoutedRepository(router, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	f := registrationFixture{ctx: ctx, catalog: catalog, repo: repo}
	email := releasePrincipal(t, f, "email", "background_paused", 1)
	credential, err := repo.CredentialByEmail(ctx, email)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	participant := backgroundParticipant(func(ctx context.Context, c identitywire.ProvisionCommand) error {
		status, err := repo.AccountStatus(ctx, c.OwnerID)
		if err != nil || status.ID != credential.User.ID {
			return errors.New("healthy owner unavailable")
		}
		return nil
	})
	coordinator := provisioning.Coordinator{Repository: repo, Memories: participant, Media: participant}
	worked := false
	for range shards.BucketCount/64 + 2 {
		worked, err = coordinator.Once(ctx)
		if worked {
			break
		}
		if err != nil && fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
	}
	if err != nil || !worked {
		t.Fatal("provisioning blocked by unrelated primary", err)
	}
	var job *jobs.Job
	for range shards.BucketCount/64 + 2 {
		job, err = repo.Claim(ctx, []string{"MAIL"}, "healthy-fixture")
		if job != nil {
			break
		}
		if err != nil && fault.Code(err) != "dependency_unavailable" {
			t.Fatal(err)
		}
	}
	if err != nil || job == nil || job.OwnerID != credential.User.ID {
		t.Fatal("mail blocked by unrelated primary", err)
	}
	if err := repo.Finish(ctx, *job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	t.Logf("Healthy B provisioning and mail lease completed in %s with A physically paused", time.Since(started))
}
