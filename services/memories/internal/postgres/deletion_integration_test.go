//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func TestAccountDeletionRequiresExactJournalAndCannotReprovision(t *testing.T) {
	ctx := context.Background()
	store := fixtureStore(t)
	dir := directory{statuses: map[string]wire.AccountStatus{}}
	owner := seed(t, store, dir)
	id := emptyMemory(t, store, dir, owner)
	slot := reservation(t, store, dir, owner, id)
	bind(t, store, dir, slot)
	if _, err := store.ApplyAttachment(ctx, readyResult(slot.Fence), dir.statuses[owner]); err != nil {
		t.Fatal(err)
	}
	status := dir.statuses[owner]
	status.State = "DELETING"
	status.Version++
	status.Generation++
	dir.statuses[owner] = status
	command := wire.DeleteCommand{
		OwnerID:       owner,
		WorkflowID:    uuid.NewString(),
		Generation:    status.Generation,
		RecoveryEpoch: store.Epoch,
	}
	for range 2 {
		receipt, err := store.DeleteAccount(ctx, command, status, keyring())
		if err != nil || !receipt.Fenced || receipt.Complete {
			t.Fatal("deletion acknowledged without durable journal", err)
		}
	}
	job, err := store.Claim(ctx, []string{"PRIVACY_JOURNAL"}, "memories-deletion-test")
	if err != nil || job == nil {
		t.Fatal("deleting owner journal blocked", err)
	}
	raw, err := store.JournalEnvelope(ctx, *job)
	if err != nil {
		t.Fatal(err)
	}
	var envelope privacy.Envelope
	if err = json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	intent, err := privacysink.Decrypt(keyring(), envelope)
	if err != nil || intent.Producer != "memories" || intent.Generation != status.Generation ||
		intent.OwnerID != owner {
		t.Fatal("incorrect deletion journal binding", err)
	}
	path := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", "memories")
	config, err := identitytls.Client(
		identitytls.Files{
			Certificate: filepath.Join(path, "cert.pem"),
			Key:         filepath.Join(path, "key.pem"),
			CA:          filepath.Join(path, "ca.pem"),
		},
		"privacy-journal",
	)
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(config)
	defer client.CloseIdleConnections()
	journal := privacysink.Client{HTTP: client, Endpoint: testkit.Endpoint(t, "MP_TEST_JOURNAL_URL", "https").String()}
	receipt, err := journal.Append(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	wrong := receipt
	wrong.Reference = privacy.HexHash([]byte("unrelated"))
	if err = store.AcknowledgePrivacy(ctx, *job, wrong); fault.Code(err) != "state_conflict" {
		t.Fatal("wrong journal accepted", err)
	}
	if err = store.AcknowledgePrivacy(ctx, *job, receipt); err != nil {
		t.Fatal(err)
	}
	if err = store.Finish(ctx, *job, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		out, err := store.DeleteAccount(ctx, command, status, keyring())
		if err != nil || !out.Complete || !out.Fenced {
			t.Fatal("durable deletion did not complete", err)
		}
	}
	var count int
	for _, query := range []string{
		`SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1`,
		`SELECT count(*) FROM app.attachment_actions WHERE owner_id=$1 AND kind='DETACH'`,
	} {
		if err := store.Pool.QueryRow(ctx, query, owner).Scan(&count); err != nil || count != 1 {
			t.Fatal("deletion retry duplicated effects", count, err)
		}
	}
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.memories WHERE owner_id=$1 AND (title<>'' OR body_markdown<>'' OR approved_location IS NOT NULL)`, owner).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("private memory metadata survived", err)
	}
	if err = store.Pool.QueryRow(ctx, `SELECT count(*) FROM app.attachment_slots WHERE owner_id=$1 AND (display_name<>'' OR caption<>'' OR descriptor<>'{}'::jsonb)`, owner).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("private attachment metadata survived", err)
	}
	old := status
	old.State = "ACTIVE"
	old.Generation = 1
	old.Version = 1
	if err = store.Provision(
		ctx,
		wire.ProvisionCommand{
			OwnerID:       owner,
			WorkflowID:    uuid.NewString(),
			Generation:    1,
			RecoveryEpoch: store.Epoch,
		},
		old,
	); fault.Code(
		err,
	) != "state_conflict" {
		t.Fatal("late provisioning accepted", err)
	}
	conflict := command
	conflict.WorkflowID = uuid.NewString()
	if _, err = store.DeleteAccount(ctx, conflict, status, keyring()); fault.Code(err) != "state_conflict" {
		t.Fatal("deletion workflow rebound", err)
	}
}
