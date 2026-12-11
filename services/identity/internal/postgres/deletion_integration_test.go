//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	command "memoryplanet/contracts/command"
	wire "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/identity/internal/deletion"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/provisioning"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type deletionParticipant func(context.Context, wire.DeleteCommand) (wire.DeleteReceipt, error)

func (f deletionParticipant) Delete(ctx context.Context, c wire.DeleteCommand) (wire.DeleteReceipt, error) {
	return f(ctx, c)
}

func TestDeletionWaitsForJournalAndEveryOwner(t *testing.T) {
	store, _ := fixtureStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owner, sessionID := seedAccount(t, store, false)
	user, err := store.Profile(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	session := identity.Session{ID: sessionID, User: user}
	// Include a pending provisioning callback and a mail job to prove late work is fenced.
	provisioningID, oldLease := uuid.NewString(), uuid.NewString()
	if _, err = store.Pool.Exec(
		ctx,
		`INSERT INTO app.account_provisioning(id,owner_id,lease_token,lease_until)
  VALUES($1,$2,$3,now()+interval '30 seconds')`,
		provisioningID,
		owner,
		oldLease,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Pool.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key)
  VALUES($1,'MAIL','account',$1,$2)`,
		owner,
		"fixture-mail:"+owner,
	); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("confirmed deletion without password data"))
	metadata := command.Metadata{Scope: "POST /api/v1/me/deletion", Key: uuid.NewString(), Hash: hash[:]}
	keys := securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}}
	result, err := store.DeleteAccount(ctx, session, metadata, user.Version, user.AuthVersion, keys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.DeletionProof(ctx, result.OperationID); fault.Code(err) != "resource_not_found" {
		t.Fatal("proof exposed before journal", err)
	}
	status, err := store.AccountStatus(ctx, owner)
	if err != nil || status.State != "DELETING" || status.Generation != 2 {
		t.Fatal("owner not immediately fenced", err)
	}
	if err = store.SessionActive(
		ctx,
		wire.SessionStatus{UserID: owner, SessionID: sessionID, AuthVersion: 1},
	); fault.Code(
		err,
	) != "authentication_required" {
		t.Fatal("old delegation remains authorized", err)
	}
	old := provisioning.Work{
		Lease: oldLease,
		Command: wire.ProvisionCommand{
			WorkflowID:    provisioningID,
			OwnerID:       owner,
			Generation:    1,
			RecoveryEpoch: store.Epoch,
		},
	}
	if err = store.CompleteProvisioningStep(ctx, old, "media"); fault.Code(err) != "state_conflict" {
		t.Fatal("late provisioning revived owner", err)
	}
	participants := map[string]deletion.Participant{}
	mediaAvailable := false
	calls := map[string]int{}
	for _, name := range []string{"memories", "media", "archives", "discovery"} {
		participants[name] = deletionParticipant(
			func(_ context.Context, c wire.DeleteCommand) (wire.DeleteReceipt, error) {
				calls[name]++
				if name == "media" && !mediaAvailable {
					return wire.DeleteReceipt{}, errors.New("fixture outage")
				}
				return wire.DeleteReceipt{
					WorkflowID:    c.WorkflowID,
					OwnerID:       c.OwnerID,
					Generation:    c.Generation,
					RecoveryEpoch: c.RecoveryEpoch,
					Participant:   name,
					Fenced:        true,
					Complete:      true,
				}, nil
			},
		)
	}
	coordinator := deletion.Coordinator{Repository: store, Participants: participants}
	if work, err := coordinator.Once(ctx); !work || err == nil {
		t.Fatal("unavailable participant not retained", err)
	}
	for _, name := range []string{"memories", "archives", "discovery"} {
		if calls[name] != 1 {
			t.Fatal("other cleanup skipped", name)
		}
	}
	retry := func() {
		t.Helper()
		if _, err := store.Pool.Exec(
			ctx,
			`UPDATE app.account_deletions SET available_at=now() WHERE id=$1`,
			result.OperationID,
		); err != nil {
			t.Fatal(err)
		}
	}
	mediaAvailable = true
	retry()
	if _, err = coordinator.Once(ctx); err != nil {
		t.Fatal(err)
	}
	status, err = store.AccountStatus(ctx, owner)
	if err != nil || status.State != "DELETING" {
		t.Fatal("finalized without independent journal receipt", err)
	}
	job, err := store.Claim(ctx, []string{"PRIVACY_JOURNAL"}, "test-privacy")
	if err != nil || job == nil {
		t.Fatal("deleting owner journal work was blocked", err)
	}
	raw, err := store.JournalEnvelope(ctx, *job)
	if err != nil {
		t.Fatal(err)
	}
	var envelope privacy.Envelope
	if json.Unmarshal(raw, &envelope) != nil {
		t.Fatal("invalid persisted envelope")
	}
	intent, err := privacysink.Decrypt(keys, envelope)
	if err != nil || intent.OwnerID != owner || intent.Generation != 2 {
		t.Fatal("incorrect journal binding", err)
	}
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", "identity")
	tlsConfig, err := identitytls.Client(
		identitytls.Files{
			Certificate: filepath.Join(directory, "cert.pem"),
			Key:         filepath.Join(directory, "key.pem"),
			CA:          filepath.Join(directory, "ca.pem"),
		},
		"privacy-journal",
	)
	if err != nil {
		t.Fatal(err)
	}
	httpClient := servicehttp.Client(tlsConfig)
	defer httpClient.CloseIdleConnections()
	sink := privacysink.Client{HTTP: httpClient, Endpoint: testkit.Endpoint(t, "MP_TEST_JOURNAL_URL", "https").String()}
	receipt, err := sink.Append(ctx, raw)
	if err != nil {
		t.Fatal("real journal delivery", err)
	}
	duplicate, err := sink.Append(ctx, raw)
	if err != nil || duplicate != receipt {
		t.Fatal("journal retry changed receipt", err)
	}
	bad := receipt
	bad.Reference = privacy.HexHash([]byte("wrong record"))
	if err = store.AcknowledgePrivacy(ctx, *job, bad); fault.Code(err) != "state_conflict" {
		t.Fatal("unrelated receipt accepted", err)
	}
	stale := *job
	stale.LeaseToken = uuid.NewString()
	if err = store.AcknowledgePrivacy(ctx, stale, receipt); fault.Code(err) != "state_conflict" {
		t.Fatal("stale job acknowledged", err)
	}
	if err = store.AcknowledgePrivacy(ctx, *job, receipt); err != nil {
		t.Fatal(err)
	}
	proof, err := store.DeletionProof(ctx, result.OperationID)
	if err != nil || proof.Command.OwnerID != owner || proof.Command.Generation != 2 ||
		proof.Command.RecoveryEpoch != store.Epoch ||
		proof.JournalReference != receipt.Reference {
		t.Fatal("durable proof mismatch", proof, err)
	}
	if _, err = store.DeletionProof(ctx, uuid.NewString()); fault.Code(err) != "resource_not_found" {
		t.Fatal("unknown proof returned", err)
	}
	if err = store.Finish(ctx, *job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	retry()
	if _, err = coordinator.Once(ctx); err != nil {
		t.Fatal(err)
	}
	status, err = store.AccountStatus(ctx, owner)
	if err != nil || status.State != "DELETED" {
		t.Fatal("cleanup did not finalize", err)
	}
	var email, handle *string
	if err = store.Pool.QueryRow(ctx, `SELECT email_normalized,handle FROM app.users WHERE id=$1`, owner).
		Scan(&email, &handle); err != nil || email != nil ||
		handle != nil {
		t.Fatal("personal account metadata not removed", err)
	}
	if calls["media"] != 2 || calls["memories"] != 1 || calls["archives"] != 1 || calls["discovery"] != 1 {
		t.Fatal("acknowledged cleanup repeated", calls)
	}
}
