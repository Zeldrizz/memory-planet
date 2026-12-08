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
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	wire "memoryplanet/contracts/events"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/telemetry"
	"memoryplanet/platform/testkit"
)

func shardBroker(t *testing.T, workload string) jetstream.JetStream {
	t.Helper()
	folder := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", workload)
	transport, err := identitytls.Client(identitytls.Files{
		Certificate: filepath.Join(folder, "cert.pem"), Key: filepath.Join(folder, "key.pem"), CA: filepath.Join(folder, "ca.pem"),
	}, "nats")
	if err != nil {
		t.Fatal(err)
	}
	connection, stream, err := events.Connect(os.Getenv("MP_TEST_NATS_URL"), nats.Secure(transport), nats.CustomInboxPrefix("_INBOX."+workload))
	if err != nil {
		t.Fatal("isolated TLS broker connection failed", err)
	}
	t.Cleanup(connection.Close)
	return stream
}

func projectionMessage(owner, epoch string, revision int64) wire.Envelope {
	return wire.Envelope{ID: uuid.NewString(), Type: "memories.owner.changed.v1", SchemaVersion: 1, Producer: "memories",
		AggregateType: "owner", AggregateID: owner, AggregateVersion: revision, Generation: 1, OwnerID: owner,
		RecoveryEpoch: epoch, OccurredAt: time.Now(), CorrelationID: uuid.NewString(), Data: json.RawMessage(`{}`)}
}

func nextDelivery(t *testing.T, ctx context.Context, pull jetstream.Consumer) jetstream.Msg {
	t.Helper()
	for ctx.Err() == nil {
		batch, err := pull.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		var message jetstream.Msg
		for item := range batch.Messages() {
			message = item
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) {
			t.Fatal(err)
		}
		if message != nil {
			return message
		}
	}
	t.Fatal("expected broker delivery did not arrive", ctx.Err())
	return nil
}

func TestRoutedProjectionConsumer(t *testing.T) {
	fixture, router, _, admins := routedProjectionFixture(t, "mp_discovery_events")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	operator := shardBroker(t, "operator")
	if _, err := events.ConfigureStream(ctx, operator, fixture.Epoch, events.StreamPolicy{Replicas: 1, MaxBytes: 128 << 20}); err != nil {
		t.Fatal(err)
	}
	subject := "mp." + fixture.Epoch + ".memories.owner.changed.v1"
	if _, err := events.ConfigureConsumer(ctx, operator, fixture.Epoch, events.DiscoveryConsumerName, []string{subject}); err != nil {
		t.Fatal(err)
	}
	producer := shardBroker(t, "memories")
	runtime := shardBroker(t, "discovery")
	pull, err := runtime.Consumer(ctx, events.StreamName(fixture.Epoch), events.DiscoveryConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	inbox, err := events.NewRoutedInbox(router)
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string]int{}
	mode := "normal"
	consumer := events.Consumer{Store: inbox, Epoch: fixture.Epoch, Effect: func(ctx context.Context, tx pgx.Tx, event wire.Envelope) error {
		calls[event.ID]++
		var storedCorrelation string
		if err := tx.QueryRow(ctx, `SELECT current_setting('app.correlation_id',true)`).Scan(&storedCorrelation); err != nil || storedCorrelation != event.CorrelationID {
			return errors.New("event causality did not reach the routed SQL transaction")
		}
		store := postgres.Store{Pool: tx, Epoch: fixture.Epoch}
		if err := store.ProjectionEvent(ctx, tx, event); err != nil {
			return err
		}
		if mode == "commit-lost" {
			var pid int
			if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				return err
			}
			_, err := admins[0].Exec(ctx, `SELECT pg_terminate_backend($1)`, pid)
			return err
		}
		if mode == "transient" {
			return errors.New("fixture domain write interrupted")
		}
		if mode == "terminal" {
			return events.ErrRevisionGap
		}
		return nil
	}}
	publish := func(event wire.Envelope) {
		t.Helper()
		body, err := event.Encode()
		if err != nil {
			t.Fatal(err)
		}
		// A fresh transport dedup key models delivery after the broker's dedup
		// window. The immutable domain event ID and bytes remain unchanged.
		if _, err := producer.PublishMsg(ctx, &nats.Msg{Subject: subject, Data: body, Header: nats.Header{jetstream.MsgIDHeader: []string{uuid.NewString()}}}); err != nil {
			t.Fatal(err)
		}
	}
	process := func(id string) {
		t.Helper()
		for range 12 {
			message := nextDelivery(t, ctx, pull)
			var received wire.Envelope
			if err := json.Unmarshal(message.Data(), &received); err != nil {
				t.Fatal(err)
			}
			if err := consumer.Process(ctx, message); err != nil {
				t.Fatal(err)
			}
			if received.ID == id {
				return
			}
		}
		t.Fatal("expected event not reached")
	}
	assertInbox := func(index int, event wire.Envelope, want int) {
		t.Helper()
		var count int
		if err := admins[index].QueryRow(ctx, `SELECT count(*) FROM runtime.inbox WHERE producer=$1 AND event_id=$2`, event.Producer, event.ID).Scan(&count); err != nil || count != want {
			t.Fatal("wrong inbox location or commit", index, count, want, err)
		}
	}
	assertRevision := func(index int, owner string, want int64) {
		t.Helper()
		var revision int64
		if err := admins[index].QueryRow(ctx, `SELECT desired_revision FROM app.owner_segments WHERE owner_id=$1`, owner).Scan(&revision); err != nil || revision != want {
			t.Fatal("projection effect and inbox diverged", index, revision, want, err)
		}
	}
	assertAcked := func() {
		t.Helper()
		info, err := pull.Info(ctx)
		if err != nil || info.NumAckPending != 0 {
			t.Fatal("delivery was not durably acknowledged", err)
		}
	}
	ownerA, ownerB := "00000000-0000-0000-0000-000000000001", "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	first := projectionMessage(ownerA, fixture.Epoch, 4)
	second := projectionMessage(ownerB, fixture.Epoch, 7)
	for index, event := range []wire.Envelope{first, second} {
		publish(event)
		process(event.ID)
		assertInbox(index, event, 1)
		assertInbox(1-index, event, 0)
		assertRevision(index, event.OwnerID, event.AggregateVersion)
	}
	assertAcked()
	publish(first)
	process(first.ID)
	if calls[first.ID] != 1 {
		t.Fatal("broker replay repeated the local effect", calls[first.ID])
	}

	retry := projectionMessage(ownerA, fixture.Epoch, 5)
	mode = "transient"
	publish(retry)
	process(retry.ID)
	assertInbox(0, retry, 0)
	assertRevision(0, ownerA, 4)
	if info, err := pull.Info(ctx); err != nil || info.NumAckPending != 1 {
		t.Fatal("failed transaction was acknowledged", err)
	}
	mode = "normal"
	process(retry.ID)
	assertInbox(0, retry, 1)
	assertRevision(0, ownerA, 5)
	if calls[retry.ID] != 2 {
		t.Fatal("failed transaction was not retried")
	}
	assertAcked()

	interrupted := projectionMessage(ownerA, fixture.Epoch, 6)
	failedBefore := testutil.ToFloat64(telemetry.Default().Events.WithLabelValues("apply", "failed"))
	appliedBefore := testutil.ToFloat64(telemetry.Default().Events.WithLabelValues("apply", "applied"))
	mode = "commit-lost"
	publish(interrupted)
	process(interrupted.ID)
	assertInbox(0, interrupted, 0)
	assertRevision(0, ownerA, 5)
	if got := testutil.ToFloat64(telemetry.Default().Events.WithLabelValues("apply", "failed")); got != failedBefore+1 {
		t.Fatal("failed outer COMMIT was not recorded as failed", failedBefore, got)
	}
	if got := testutil.ToFloat64(telemetry.Default().Events.WithLabelValues("apply", "applied")); got != appliedBefore {
		t.Fatal("failed outer COMMIT was incorrectly recorded as applied", appliedBefore, got)
	}
	mode = "normal"
	process(interrupted.ID)
	assertInbox(0, interrupted, 1)
	assertRevision(0, ownerA, 6)
	assertAcked()

	fenced := projectionMessage(ownerA, fixture.Epoch, 7)
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	publish(fenced)
	process(fenced.ID)
	assertInbox(0, fenced, 0)
	assertRevision(0, ownerA, 6)
	if calls[fenced.ID] != 0 {
		t.Fatal("stale route reached the domain handler")
	}
	healthy := projectionMessage(ownerB, fixture.Epoch, 8)
	publish(healthy)
	process(healthy.ID)
	assertInbox(1, healthy, 1)
	assertRevision(1, ownerB, 8)
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	process(fenced.ID)
	assertInbox(0, fenced, 1)
	assertRevision(0, ownerA, 7)
	assertAcked()

	terminal := projectionMessage(ownerA, fixture.Epoch, 8)
	mode = "terminal"
	publish(terminal)
	process(terminal.ID)
	assertInbox(0, terminal, 0)
	assertRevision(0, ownerA, 7)
	var reason string
	if err := admins[0].QueryRow(ctx, `SELECT reason_code FROM runtime.quarantine WHERE event_id=$1`, terminal.ID).Scan(&reason); err != nil || reason != "revision_gap" {
		t.Fatal("terminal effect not durably quarantined", reason, err)
	}
	assertAcked()
	mode = "normal"
	publish(terminal)
	process(terminal.ID)
	if calls[terminal.ID] != 1 {
		t.Fatal("quarantine replayed without operator approval")
	}
	if err := inbox.RequestReplay(ctx, ownerB, terminal.Producer, terminal.ID); err == nil {
		t.Fatal("wrong owner selected quarantine on another shard")
	}
	if err := inbox.RequestReplay(ctx, "123e4567-e89b-12d3-a456-426614174000", terminal.Producer, terminal.ID); err == nil {
		t.Fatal("wrong owner on the same physical shard could approve replay")
	}
	var approved bool
	if err := admins[0].QueryRow(ctx, `SELECT replay_requested_at IS NOT NULL FROM runtime.quarantine WHERE event_id=$1`, terminal.ID).Scan(&approved); err != nil || approved {
		t.Fatal("failed owner check changed replay state", err)
	}
	if err := inbox.RequestReplay(ctx, ownerA, terminal.Producer, terminal.ID); err != nil {
		t.Fatal(err)
	}
	publish(terminal)
	process(terminal.ID)
	assertInbox(0, terminal, 1)
	assertRevision(0, ownerA, 8)
	var resolved bool
	if err := admins[0].QueryRow(ctx, `SELECT resolved_at IS NOT NULL FROM runtime.quarantine WHERE event_id=$1`, terminal.ID).Scan(&resolved); err != nil || !resolved {
		t.Fatal("approved replay did not resolve quarantine", err)
	}

	conflict := first
	conflict.Data = json.RawMessage(`{"changed":true}`)
	publish(conflict)
	process(conflict.ID)
	if calls[first.ID] != 1 {
		t.Fatal("conflicting envelope reached domain code")
	}
	assertRevision(0, ownerA, 8)
	assertAcked()

	raw := []byte(`{"owner_id":"../../untrusted","unexpected":true}`)
	if _, err := producer.PublishMsg(ctx, &nats.Msg{Subject: subject, Data: raw}); err != nil {
		t.Fatal(err)
	}
	if err := consumer.Process(ctx, nextDelivery(t, ctx, pull)); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(append(append([]byte(subject), 0), raw...))
	index := 0
	if int(digest[0])<<4|int(digest[1])>>4 >= 2048 {
		index = 1
	}
	var retained []byte
	if err := admins[index].QueryRow(ctx, `SELECT body FROM runtime.rejected_messages WHERE message_sha256=$1`, digest[:]).Scan(&retained); err != nil || string(retained) != string(raw) {
		t.Fatal("invalid envelope evidence not stored by transport hash", err)
	}
	assertAcked()

	foreign := projectionMessage(ownerB, uuid.NewString(), 9)
	// Publish under the current transport subject with an inconsistent body epoch.
	publish(foreign)
	process(foreign.ID)
	assertInbox(1, foreign, 0)
	assertRevision(1, ownerB, 8)
	if calls[foreign.ID] != 0 {
		t.Fatal("foreign epoch reached domain code")
	}
	assertAcked()
	t.Log("Real TLS NATS delivery preserved owner-local inbox/effect atomicity, redelivery, quarantine, approved replay, generation fencing and independent healthy-shard processing")
}

// The fixture invokes this after pausing its first PostgreSQL container. No
// migration, readiness query or connection to that primary is allowed here.
func TestRoutedConsumerWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_discovery_events")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	directory := t.TempDir()
	catalog, err := shards.NewCatalog(shards.Spec{
		Format: 1, MapVersion: 1, Service: "discovery", RecoveryEpoch: fixture.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for index, name := range []string{"a.dsn", "b.dsn"} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(fixture.Nodes[index].RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	router, err := shards.Open(ctx, catalog, directory, shards.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	inbox, err := events.NewRoutedInbox(router)
	if err != nil {
		t.Fatal(err)
	}
	runtime := shardBroker(t, "discovery")
	pull, err := runtime.Consumer(ctx, events.StreamName(fixture.Epoch), events.DiscoveryConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	event := projectionMessage("adfc0d35-6c8a-40b3-a994-ce91a4ad7e93", fixture.Epoch, 9)
	body, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	producer := shardBroker(t, "memories")
	if err := (events.JetStreamPublisher{Stream: producer}).Publish(ctx, event.Subject(), event.ID, body); err != nil {
		t.Fatal(err)
	}
	consumer := events.Consumer{Store: inbox, Epoch: fixture.Epoch, Effect: func(ctx context.Context, tx pgx.Tx, event wire.Envelope) error {
		return (&postgres.Store{Pool: tx, Epoch: fixture.Epoch}).ProjectionEvent(ctx, tx, event)
	}}
	message := nextDelivery(t, ctx, pull)
	if err := consumer.Process(ctx, message); err != nil {
		t.Fatal("unrelated unavailable primary blocked a healthy owner delivery", err)
	}
	if err := router.WithOwner(ctx, event.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var revision int64
		var applied bool
		if err := tx.QueryRow(ctx, `SELECT desired_revision,EXISTS(SELECT FROM runtime.inbox WHERE producer=$2 AND event_id=$3)
          FROM app.owner_segments WHERE owner_id=$1`, event.OwnerID, event.Producer, event.ID).Scan(&revision, &applied); err != nil {
			return err
		}
		if revision != 9 || !applied {
			return errors.New("healthy shard did not commit inbox and projection")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	info, err := pull.Info(ctx)
	if err != nil || info.NumAckPending != 0 {
		t.Fatal("healthy owner delivery was not acknowledged", err)
	}
}
