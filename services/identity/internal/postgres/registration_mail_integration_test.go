//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/registration"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/shards"
)

type registrationFinishGate struct {
	registration.Repository
	reached bool
}

func (g *registrationFinishGate) Finish(context.Context, registration.Work, registration.Proof) error {
	g.reached = true
	return errors.New("fixture coordinator finish unavailable")
}

func TestRoutedRegistrationMailVisibility(t *testing.T) {
	f := registrationDatabase(t)
	email := releasePrincipal(t, f, "email", "mail_gate", 0)
	handle := releasePrincipal(t, f, "handle", "mail_gate", 0)
	payload := releasePayload(t, f, email, handle, 1)
	engine := f.store.Engine()
	if err := engine.Start(f.ctx, payload); err != nil {
		t.Fatal(err)
	}
	gate := &registrationFinishGate{Repository: f.store}
	engine.Repository = gate
	for range 2 * (shards.BucketCount/64 + 2) {
		_, err := engine.Once(f.ctx)
		if gate.reached {
			if err == nil {
				t.Fatal("coordinator finish failure was hidden")
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !gate.reached {
		t.Fatal("registration did not reach coordinator completion")
	}
	// The actual API and worker can provision the owner while its independent
	// login coordinator is still pending. Supply only those participant ACKs.
	if _, err := f.admins[1].Exec(f.ctx, `UPDATE app.users SET provisioned_at=now() WHERE id=$1`, payload.Owner); err != nil {
		t.Fatal(err)
	}
	if _, err := f.repo.CredentialByEmail(f.ctx, email); fault.Code(err) != "resource_not_found" {
		t.Fatal("unfinished email directory unexpectedly active", err)
	}
	for range shards.BucketCount/64 + 2 {
		job, err := f.repo.Claim(f.ctx, []string{"MAIL"}, "mail-visibility-fixture")
		if err != nil {
			t.Fatal(err)
		}
		if job != nil {
			t.Fatal("verification mail became claimable before the login directory committed")
		}
	}
	// A pending registration must not hide another owner's ready mail from
	// the same 64-bucket queue window.
	otherEmail := releasePrincipal(t, f, "email", "mail_ready", 1)
	otherHandle := releasePrincipal(t, f, "handle", "mail_ready", 0)
	other := releasePayload(t, f, otherEmail, otherHandle, 1)
	firstBucket, _ := shards.OwnerBucket(payload.Owner)
	for {
		bucket, _ := shards.OwnerBucket(other.Owner)
		if bucket/64 == firstBucket/64 {
			break
		}
		other.Owner = uuid.NewString()
		other.Registration.ID = other.Owner
	}
	if _, err := f.emailAdmin(t, email).Exec(f.ctx, `UPDATE app.registration_workflows SET available_at=now()+interval '1 day' WHERE email=$1`, email); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Engine().Start(f.ctx, other); err != nil {
		t.Fatal(err)
	}
	f.pump(t, f.store.Engine(), otherEmail)
	if _, err := f.admins[1].Exec(f.ctx, `UPDATE app.users SET provisioned_at=now() WHERE id=$1`, other.Owner); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(f.ctx, `UPDATE app.jobs SET available_at=now()-interval '1 hour' WHERE owner_id=$1 AND kind='MAIL'`, payload.Owner); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[0].Exec(f.ctx, `UPDATE app.runtime_control SET restore_required=true WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	ready, sawUnavailable := false, false
	for range 2 * (shards.BucketCount/64 + 2) {
		job, err := f.repo.Claim(f.ctx, []string{"MAIL"}, "mail-fairness-fixture")
		if fault.Code(err) == "dependency_unavailable" {
			sawUnavailable = true
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if job == nil {
			continue
		}
		if job.OwnerID != other.Owner {
			t.Fatal("unfinished registration released mail ahead of the ready account")
		}
		if err := f.repo.Finish(f.ctx, *job, "SUCCEEDED"); err != nil {
			t.Fatal(err)
		}
		ready = true
		break
	}
	if _, err := f.admins[0].Exec(f.ctx, `UPDATE app.runtime_control SET restore_required=false WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	if !sawUnavailable || !ready {
		t.Fatal("unavailable login was hidden or starved ready mail in its queue window", sawUnavailable, ready)
	}
	var attempts int
	if err := f.admins[1].QueryRow(f.ctx, `SELECT attempt_count FROM app.jobs WHERE owner_id=$1 AND kind='MAIL'`, payload.Owner).Scan(&attempts); err != nil || attempts != 0 {
		t.Fatal("waiting for registration consumed a mail delivery attempt", attempts, err)
	}

	engine.Repository = f.store
	f.retryNow(t, email)
	f.pump(t, engine, email)
	// Wait for the ordinary one-second postponement instead of altering the
	// job's persisted eligibility to make the test pass.
	deadline := time.Now().Add(3 * time.Second)
	var job *jobs.Job
	for job == nil && time.Now().Before(deadline) {
		var err error
		job, err = f.repo.Claim(f.ctx, []string{"MAIL"}, "mail-ready-fixture")
		if err != nil {
			t.Fatal(err)
		}
		if job == nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if job == nil {
		t.Fatal("finished registration did not release its mail")
	}
	if job.OwnerID != payload.Owner {
		t.Fatal("mail was released for another owner")
	}
	auth, err := identity.NewService(f.repo, routingKeys(), routingKeys(), "http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	// This repository fixture issues a raw challenge hash. Token signing and
	// actual SMTP delivery are exercised by the full-process HTTP scenario.
	if err := f.repo.VerifyEmail(f.ctx, payload.Challenge.TokenHash, payload.Owner, 1); err != nil {
		t.Fatal("verification after mail release", err)
	}
	if login, err := auth.Login(f.ctx, email, routedPassword); err != nil || login.User.ID != payload.Owner {
		t.Fatal("mail release did not imply usable verified login", err)
	}

	// Exhaustion is terminal queue maintenance. It must still be committed
	// when the login directory cannot admit a fresh mail delivery.
	if _, err := f.emailAdmin(t, email).Exec(f.ctx, `UPDATE app.login_directory SET state='RESERVED' WHERE kind='email' AND login=$1`, email); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(f.ctx, `UPDATE app.jobs SET max_attempts=attempt_count,lease_until=now()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	for range shards.BucketCount/64 + 2 {
		if next, err := f.repo.Claim(f.ctx, []string{"MAIL"}, "mail-expiry-fixture"); err != nil || next != nil {
			t.Fatal("exhausted mail was reclaimed or blocked by its login", err)
		}
	}
	var state string
	if err := f.admins[1].QueryRow(f.ctx, `SELECT state FROM app.jobs WHERE id=$1`, job.ID).Scan(&state); err != nil || state != "FAILED" {
		t.Fatal("exhausted mail did not become terminal", state, err)
	}
	if _, err := f.emailAdmin(t, email).Exec(f.ctx, `UPDATE app.login_directory SET state='ACTIVE' WHERE kind='email' AND login=$1`, email); err != nil {
		t.Fatal(err)
	}
}
