//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/testkit"
)

func bindingBroker(t *testing.T, name string) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", name)
	tlsConfig, err := identitytls.Client(identitytls.Files{Certificate: filepath.Join(directory, "cert.pem"), Key: filepath.Join(directory, "key.pem"), CA: filepath.Join(directory, "ca.pem")}, "nats")
	if err != nil {
		t.Fatal(err)
	}
	conn, js, err := events.Connect(os.Getenv("MP_TEST_NATS_URL"), nats.Secure(tlsConfig), nats.CustomInboxPrefix("_INBOX."+name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return conn, js
}

func bindingMessage(t *testing.T, consumer jetstream.Consumer, wait time.Duration) jetstream.Msg {
	t.Helper()
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(wait))
	if err != nil {
		t.Fatal(err)
	}
	var result jetstream.Msg
	for message := range batch.Messages() {
		if result != nil {
			t.Fatal("unbounded delivery")
		}
		result = message
	}
	if result == nil || batch.Error() != nil {
		t.Fatal("missing binding message", batch.Error())
	}
	return result
}

func TestRoutedAttachmentBindingDelivery(t *testing.T) {
	f := newMediaOwnedFixture(t, "mp_media_binding", true)
	owner := f.account(t, "shard-b")
	admission, _, _ := f.image(t, owner)
	asset, memory := admission.Fence.AssetID, admission.Fence.MemoryID
	_, router := mediaRouter(t, testkit.SQLShards(t, "mp_media_binding"))
	inbox, err := events.NewRoutedInbox(router)
	if err != nil {
		t.Fatal(err)
	}
	effect := f.repository.AttachmentBoundEvent
	processor := events.Consumer{Store: inbox, Epoch: f.epoch, Effect: effect}
	payload, err := json.Marshal(attachments.Binding{AssetID: asset, MemoryID: memory, Revision: 3})
	if err != nil {
		t.Fatal(err)
	}
	event := wire.Envelope{ID: uuid.NewString(), Type: "memories.attachment.bound.v1", Producer: "memories",
		AggregateType: "attachment", AggregateID: asset, AggregateVersion: 3, Generation: 1, OwnerID: owner.ID,
		RecoveryEpoch: f.epoch, SchemaVersion: 1, OccurredAt: time.Now(), Data: payload}
	var beforeState, afterState []byte
	if err := f.admins[1].QueryRow(t.Context(), `SELECT jsonb_build_array(to_jsonb(a),to_jsonb(q))
        FROM app.physical_assets a JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1`, asset).Scan(&beforeState); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("effect aborted before inbox commit")
	if err := inbox.Apply(t.Context(), f.epoch, event, func(ctx context.Context, tx pgx.Tx, e wire.Envelope) error {
		if err := effect(ctx, tx, e); err != nil {
			return err
		}
		return failed
	}); !errors.Is(err, failed) {
		t.Fatal("rollback fault not reached", err)
	}
	var count int
	if err := f.admins[1].QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.binding_receipts)+(SELECT count(*) FROM runtime.inbox WHERE producer='memories')`).Scan(&count); err != nil || count != 0 {
		t.Fatal("receipt escaped failed inbox transaction", count, err)
	}

	_, sender := bindingBroker(t, "memories")
	connection, receiver := bindingBroker(t, "media")
	consumer, err := receiver.Consumer(t.Context(), events.StreamName(f.epoch), events.MediaLifecycleConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sender.Publish(t.Context(), event.Subject(), raw); err != nil {
		t.Fatal(err)
	}
	first := bindingMessage(t, consumer, time.Second)
	// Commit the actual domain effect, then lose the runtime connection before
	// sending an ACK. Keep the deployed 30-second AckWait unchanged.
	if err := inbox.Apply(t.Context(), f.epoch, event, effect); err != nil {
		t.Fatal(err)
	}
	metadata, err := first.Metadata()
	if err != nil || metadata.NumDelivered != 1 {
		t.Fatal(metadata, err)
	}
	connection.Close()
	_, restarted := bindingBroker(t, "media")
	consumer, err = restarted.Consumer(t.Context(), events.StreamName(f.epoch), events.MediaLifecycleConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("SQL receipt committed; awaiting real broker redelivery after connection loss without ACK")
	repeated := bindingMessage(t, consumer, 35*time.Second)
	metadata, err = repeated.Metadata()
	if err != nil || metadata.NumDelivered < 2 {
		t.Fatal("broker did not redeliver the unacknowledged message", metadata, err)
	}
	if err := processor.Process(t.Context(), repeated); err != nil {
		t.Fatal(err)
	}

	deliver := func(e wire.Envelope, subject string) {
		t.Helper()
		raw, err := e.Encode()
		if err != nil {
			t.Fatal(err)
		}
		// No Nats-Msg-Id here: exercise durable application deduplication.
		if _, err := sender.Publish(t.Context(), subject, raw); err != nil {
			t.Fatal(err)
		}
		if err := processor.Process(t.Context(), bindingMessage(t, consumer, time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	deliver(event, event.Subject())
	old := event
	old.ID = uuid.NewString()
	old.AggregateVersion = 2
	old.Data, _ = json.Marshal(attachments.Binding{AssetID: asset, MemoryID: memory, Revision: 2})
	deliver(old, old.Subject())
	var revision int64
	var savedEvent string
	if err := f.admins[1].QueryRow(t.Context(), `SELECT logical_revision,last_event_id::text FROM app.binding_receipts WHERE asset_id=$1`, asset).Scan(&revision, &savedEvent); err != nil || revision != 3 || savedEvent != event.ID {
		t.Fatal("old notification rewrote the receipt", revision, savedEvent, err)
	}
	for _, change := range []func(*wire.Envelope){
		func(e *wire.Envelope) {
			e.Data, _ = json.Marshal(attachments.Binding{AssetID: asset, MemoryID: uuid.NewString(), Revision: e.AggregateVersion})
		},
		func(e *wire.Envelope) { e.OwnerID = f.account(t, "shard-b").ID },
		func(e *wire.Envelope) { e.Generation++ },
	} {
		invalid := event
		invalid.ID = uuid.NewString()
		change(&invalid)
		deliver(invalid, invalid.Subject())
	}
	malformed := event
	malformed.ID = uuid.NewString()
	malformed.Data = json.RawMessage(`{"asset_id":"` + asset + `","memory_id":"` + memory + `","revision":null}`)
	deliver(malformed, malformed.Subject())
	if err := f.admins[1].QueryRow(t.Context(), `SELECT count(*) FROM runtime.quarantine WHERE producer='memories' AND reason_code='unsupported_event'`).Scan(&count); err != nil || count != 1 {
		t.Fatal("malformed revision did not enter quarantine", count, err)
	}
	if err := f.admins[1].QueryRow(t.Context(), `SELECT count(*) FROM runtime.quarantine WHERE producer='memories' AND reason_code='revision_gap'`).Scan(&count); err != nil || count != 3 {
		t.Fatal("unmatched binding did not enter durable quarantine", count, err)
	}
	if err := f.admins[0].QueryRow(t.Context(), `SELECT count(*) FROM app.binding_receipts`).Scan(&count); err != nil || count != 0 {
		t.Fatal("receipt leaked to another primary", count, err)
	}
	if err := f.admins[1].QueryRow(t.Context(), `SELECT jsonb_build_array(to_jsonb(a),to_jsonb(q))
        FROM app.physical_assets a JOIN app.storage_accounts q ON q.owner_id=a.owner_id WHERE a.id=$1`, asset).Scan(&afterState); err != nil || string(beforeState) != string(afterState) {
		t.Fatal("notification changed physical or quota authority", err)
	}
	// The SQL guard independently rejects an in-place rebinding.
	if _, err := f.admins[1].Exec(t.Context(), `UPDATE app.binding_receipts SET memory_id=$2 WHERE asset_id=$1`, asset, uuid.NewString()); err == nil {
		t.Fatal("database allowed in-place memory substitution")
	}
	if _, err := f.admins[1].Exec(t.Context(), `UPDATE app.physical_assets SET generation=generation+1 WHERE id=$1`, asset); err != nil {
		t.Fatal(err)
	}
	stale := event
	stale.ID = uuid.NewString()
	deliver(stale, stale.Subject())
	if err := f.admins[1].QueryRow(t.Context(), `SELECT generation,logical_revision FROM app.binding_receipts WHERE asset_id=$1`, asset).Scan(&count, &revision); err != nil || count != 1 || revision != 3 {
		t.Fatal("old generation changed retained confirmation", count, revision, err)
	}
}
