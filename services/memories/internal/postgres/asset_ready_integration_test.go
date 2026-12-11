//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/events"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/assetrefresh"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
)

type readyIdentityFunc func(context.Context, string) (identity.AccountStatus, error)

func (f readyIdentityFunc) Status(ctx context.Context, id string) (identity.AccountStatus, error) {
	return f(ctx, id)
}

func readyBroker(t *testing.T, name string) jetstream.JetStream {
	t.Helper()
	root := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", name)
	config, err := identitytls.Client(identitytls.Files{Certificate: filepath.Join(root, "cert.pem"), Key: filepath.Join(root, "key.pem"), CA: filepath.Join(root, "ca.pem")}, "nats")
	if err != nil {
		t.Fatal(err)
	}
	conn, js, err := events.Connect(os.Getenv("MP_TEST_NATS_URL"), nats.Secure(config), nats.CustomInboxPrefix("_INBOX."+name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return js
}

// bindingPublisher observes the real server reply but can withhold it from
// the application, as when a Publish call returns with an unknown outcome.
type bindingPublisher struct {
	jetstream.JetStream
	eventID string
	ack     *jetstream.PubAck
	loseAck bool
}

func (p *bindingPublisher) Publish(ctx context.Context, subject string, body []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	var event wire.Envelope
	if err := json.Unmarshal(body, &event); err != nil {
		return nil, err
	}
	ack, err := p.JetStream.Publish(ctx, subject, body, opts...)
	if event.ID == p.eventID {
		p.ack = ack
		if err == nil && p.loseAck {
			return nil, nats.ErrTimeout
		}
	}
	return ack, err
}

func verifyBindingOutboxRetry(t *testing.T, f memoryReadFixture, router *shards.Router) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var id string
	err := f.admins[1].QueryRow(ctx, `SELECT min(event_id::text) FROM runtime.outbox WHERE owner_id=$1
		AND convert_from(envelope,'UTF8')::jsonb->>'type'='memories.attachment.bound.v1' HAVING count(*)=1`, f.b).Scan(&id)
	if err != nil {
		t.Fatal("binding did not create exactly one outbox event", err)
	}
	untilBinding := func(publish *bindingPublisher) error {
		t.Helper()
		outbox, err := events.NewRoutedOutbox(router)
		if err != nil {
			t.Fatal(err)
		}
		relay := events.Relay{Repository: outbox, Publisher: events.JetStreamPublisher{Stream: publish}, Producer: "memories", Epoch: f.source.Epoch}
		// Earlier projection changes can be queued before the attachment binding.
		for {
			worked, err := relay.Once(ctx)
			if publish.ack != nil {
				return err
			}
			if !worked || err != nil {
				t.Fatalf("relay did not reach the binding event: worked=%v, error=%v", worked, err)
			}
		}
	}
	original := &bindingPublisher{JetStream: readyBroker(t, "memories"), eventID: id, loseAck: true}
	publishErr := untilBinding(original)
	if publishErr == nil || original.ack.Duplicate {
		t.Fatal("first publication did not receive a real broker acknowledgement", publishErr)
	}
	var due time.Time
	var attempts int
	var dispatched, leased bool
	err = f.admins[1].QueryRow(ctx, `SELECT available_at, attempts, dispatched_at IS NOT NULL, lease_token IS NOT NULL
		FROM runtime.outbox WHERE event_id=$1`, id).Scan(&due, &attempts, &dispatched, &leased)
	if err != nil || attempts != 1 || dispatched || leased {
		t.Fatal("unknown acknowledgement did not leave the event available for retry", attempts, dispatched, leased, publishErr, err)
	}
	select {
	case <-time.After(time.Until(due) + 10*time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	restarted := &bindingPublisher{JetStream: readyBroker(t, "memories"), eventID: id}
	if err := untilBinding(restarted); err != nil || !restarted.ack.Duplicate || restarted.ack.Sequence != original.ack.Sequence {
		t.Fatal("relay retry did not reuse the original JetStream sequence", err)
	}
	err = f.admins[1].QueryRow(ctx, `SELECT attempts=2 AND dispatched_at IS NOT NULL AND lease_token IS NULL
		FROM runtime.outbox WHERE event_id=$1`, id).Scan(&dispatched)
	if err != nil || !dispatched {
		t.Fatal("relay did not finish its original outbox record", err)
	}

	// The isolated broker serves later fixture cases too. Acknowledge this
	// verified event on its durable so it cannot enter another test's inbox.
	media := readyBroker(t, "media")
	consumer, err := media.Consumer(ctx, events.StreamName(f.source.Epoch), events.MediaLifecycleConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for message := range batch.Messages() {
		if message.Headers().Get("Nats-Msg-Id") != id {
			t.Fatal("broker changed the binding event identity")
		}
		if err := message.DoubleAck(ctx); err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count != 1 || batch.Error() != nil {
		t.Fatal("binding event did not reach its consumer", count, batch.Error())
	}
}

func TestRoutedAssetReadyInboxAndFencedRefresh(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_ready")
	prepareCommandOwners(t, f)
	_, router := memoryReadRouterWithLimit(t, f.source, 1, 1)
	logical, err := postgres.NewRoutedAttachments(router)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := postgres.NewRoutedJobs(router)
	if err != nil {
		t.Fatal(err)
	}
	status := commandAuthority(f).statuses[f.b]
	input := routedReservation(f.b, f.records[f.b][0], f.source.Epoch)
	slot, err := logical.ReserveAttachment(t.Context(), actorSnapshot(f, f.b), input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = logical.BindAttachment(t.Context(), actorSnapshot(f, f.b), slot.Fence); err != nil {
		t.Fatal(err)
	}
	if _, err = logical.BindAttachment(t.Context(), actorSnapshot(f, f.b), slot.Fence); err != nil {
		t.Fatal("binding replay failed", err)
	}
	verifyBindingOutboxRetry(t, f, router)
	physical := readyResult(slot.Fence)
	physical.Revision = 4
	payload, _ := json.Marshal(map[string]string{"asset_id": input.AssetID, "state": "READY"})
	event := wire.Envelope{ID: uuid.NewString(), Type: "media.asset.ready.v1", Producer: "media", AggregateType: "asset", AggregateID: input.AssetID, AggregateVersion: physical.Revision, Generation: slot.Fence.AssetGeneration, OwnerID: f.b, RecoveryEpoch: f.source.Epoch, SchemaVersion: 1, OccurredAt: time.Now()}
	event.Data = payload
	incoming, err := events.NewRoutedInbox(router)
	if err != nil {
		t.Fatal(err)
	}
	processor := events.Consumer{Store: incoming, Epoch: f.source.Epoch, Effect: repo.AssetReadyEvent}
	sender := readyBroker(t, "media")
	receiver := readyBroker(t, "memories")
	consumer, err := receiver.Consumer(t.Context(), events.StreamName(f.source.Epoch), events.MemoriesMediaConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	deliver := func(event wire.Envelope, subject string) {
		t.Helper()
		raw, err := event.Encode()
		if err != nil {
			t.Fatal(err)
		}
		// Bypass only the broker's optional dedup window. The application event
		// identity stays unchanged, as with redelivery after that window.
		if _, err := sender.Publish(t.Context(), subject, raw); err != nil {
			t.Fatal(err)
		}
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for message := range batch.Messages() {
			if err := processor.Process(t.Context(), message); err != nil {
				t.Fatal(err)
			}
			count++
		}
		if count != 1 || batch.Error() != nil {
			t.Fatal("missing broker delivery", count, batch.Error())
		}
	}
	deliver(event, event.Subject())
	deliver(event, event.Subject())
	var count, other int
	if err := f.admins[1].QueryRow(t.Context(), `SELECT count(*) FROM app.jobs WHERE kind='ASSET_REFRESH'`).Scan(&count); err != nil || count != 1 {
		t.Fatal("duplicate created work", count, err)
	}
	if err := f.admins[0].QueryRow(t.Context(), `SELECT count(*) FROM app.jobs WHERE kind='ASSET_REFRESH'`).Scan(&other); err != nil || other != 0 {
		t.Fatal("work leaked to unrelated primary", other, err)
	}
	conflict := event
	conflict.AggregateVersion++
	deliver(conflict, event.Subject())
	wrongEpoch := event
	wrongEpoch.ID = uuid.NewString()
	wrongEpoch.RecoveryEpoch = uuid.NewString()
	deliver(wrongEpoch, event.Subject())
	// Rejections have no trusted owner; their diagnostic digest selects a
	// bucket independently of the original event owner's bucket.
	for _, reason := range []string{"conflicting_delivery", "invalid_envelope"} {
		total := 0
		for _, admin := range f.admins {
			if err := admin.QueryRow(t.Context(), `SELECT count(*) FROM runtime.rejected_messages WHERE reason_code=$1`, reason).Scan(&count); err != nil {
				t.Fatal(err)
			}
			total += count
		}
		if total != 1 {
			t.Fatal("invalid delivery was not rejected", reason, total)
		}
	}
	first := requireOwnedJob(t, repo, assetrefresh.Kind)
	var calls atomic.Int32
	var expire atomic.Bool
	expire.Store(true)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request attachments.ReadyRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.OwnerID != f.b || request.MemoryID != input.MemoryID || request.Generation != 1 || request.RecoveryEpoch != f.source.Epoch {
			t.Error("wrong scoped ready read", request, err)
			http.Error(w, "bad", 400)
			return
		}
		// The real router has one connection per primary. A retained SQL root
		// during the HTTP call makes this query fail rather than hiding behind
		// another connection in the same process.
		err := router.WithOwner(r.Context(), f.b, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
			var n int
			return tx.QueryRow(ctx, "SELECT 1").Scan(&n)
		})
		if err != nil {
			t.Error("SQL root retained during HTTP", err)
			http.Error(w, "busy", 503)
			return
		}
		if expire.Swap(false) {
			if _, err := f.admins[1].Exec(r.Context(), `UPDATE app.jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, first.ID); err != nil {
				t.Error(err)
				http.Error(w, "db", 503)
				return
			}
		}
		_ = json.NewEncoder(w).Encode(attachments.ReadyAsset{AssetID: input.AssetID, Generation: 1, Revision: physical.Revision, Descriptor: attachments.ReadyDescriptor{Descriptor: physical.Descriptor, DisplayName: "physical-name.png", Kind: "IMAGE"}})
	}))
	defer server.Close()
	refresh := assetrefresh.Service{Repository: repo, Identity: readyIdentityFunc(func(context.Context, string) (identity.AccountStatus, error) { return status, nil }), Media: assetrefresh.HTTPMedia{RPC: servicehttp.RPC{HTTP: server.Client(), Endpoint: server.URL}}}
	if err := refresh.Run(t.Context(), first); fault.Code(err) != "state_conflict" {
		t.Fatal("expired lease changed attachment", err)
	}
	var before, after int64
	if err := f.admins[1].QueryRow(t.Context(), `SELECT physical_revision FROM app.attachment_slots WHERE id=$1`, input.AssetID).Scan(&before); err != nil || before != 0 {
		t.Fatal("old worker applied outcome", before, err)
	}
	second := requireOwnedJob(t, repo, assetrefresh.Kind)
	if second.LeaseToken == first.LeaseToken {
		t.Fatal("lease was reused")
	}
	if err := refresh.Run(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	if err := refresh.Run(t.Context(), second); err != nil {
		t.Fatal("repeat changed exact result", err)
	}
	if calls.Load() != 2 {
		t.Fatal("already applied result caused another source call", calls.Load())
	}
	if err := f.admins[1].QueryRow(t.Context(), `SELECT physical_revision FROM app.attachment_slots WHERE id=$1`, input.AssetID).Scan(&after); err != nil || after != physical.Revision {
		t.Fatal("ready result not applied", after, err)
	}
	if err := repo.Finish(t.Context(), second, "SUCCEEDED"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admins[1].Exec(t.Context(), `UPDATE app.attachment_slots SET generation=generation+1 WHERE id=$1`, input.AssetID); err != nil {
		t.Fatal(err)
	}
	stale := event
	stale.ID = uuid.NewString()
	deliver(stale, stale.Subject())
	if err := f.admins[1].QueryRow(t.Context(), `SELECT count(*) FROM app.jobs WHERE kind='ASSET_REFRESH'`).Scan(&count); err != nil || count != 1 {
		t.Fatal("old generation created work", count, err)
	}
}
