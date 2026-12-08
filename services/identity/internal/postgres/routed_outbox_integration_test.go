//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

type ownedPublisher func(context.Context, string, string, []byte) error

func (p ownedPublisher) Publish(ctx context.Context, s, id string, b []byte) error {
	return p(ctx, s, id, b)
}

func ownedEvent(owner, epoch string) wire.Envelope {
	return wire.Envelope{ID: uuid.NewString(), Producer: "identity", Type: "identity.account.created.v1", SchemaVersion: 1,
		AggregateType: "account", AggregateID: owner, AggregateVersion: 1, Generation: 1, OwnerID: owner,
		RecoveryEpoch: epoch, OccurredAt: time.Now(), Data: []byte(`{}`)}
}

func ownedBroker(t *testing.T, role string) jetstream.JetStream {
	t.Helper()
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", role)
	tls, err := identitytls.Client(identitytls.Files{Certificate: filepath.Join(directory, "cert.pem"), Key: filepath.Join(directory, "key.pem"), CA: filepath.Join(directory, "ca.pem")}, "nats")
	if err != nil {
		t.Fatal(err)
	}
	conn, js, err := events.Connect(testkit.Endpoint(t, "MP_TEST_NATS_URL", "tls").String(), nats.Secure(tls), nats.CustomInboxPrefix("_INBOX."+role))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	return js
}

func claimOutbox(t *testing.T, ctx context.Context, store events.OutboxRepository) events.Delivery {
	t.Helper()
	for range shards.BucketCount/64 + 2 {
		d, err := store.Claim(ctx)
		if errors.Is(err, events.ErrNoEvent) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	t.Fatal("event not claimed within a complete map scan")
	return events.Delivery{}
}

func appendOwnedEvent(t *testing.T, f registrationFixture, owner string) wire.Envelope {
	t.Helper()
	e := ownedEvent(owner, f.epoch)
	if err := f.router.WithOwner(f.ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error { return events.Append(ctx, tx, e) }); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestIdentityOwnedOutbox(t *testing.T) {
	f := registrationDatabaseFor(t, "mp_identity_outbox")
	first := releasePayload(t, f, "outbox@example.test", "outbox_owner", 0).Owner
	second := releasePayload(t, f, "outbox_b@example.test", "outbox_second", 1).Owner
	store, err := f.repo.OutboxRepository()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("broker accepted response lost and exact replay acknowledged", func(t *testing.T) {
		publisher := events.JetStreamPublisher{Stream: ownedBroker(t, "identity")}
		operator := ownedBroker(t, "operator")
		e := ownedEvent(first, f.epoch)
		name := "outbox_" + uuid.NewString()
		consumer, err := operator.CreateConsumer(f.ctx, events.StreamName(f.epoch), jetstream.ConsumerConfig{Name: name, Durable: name,
			FilterSubject: e.Subject(), DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckExplicitPolicy})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = operator.DeleteConsumer(context.Background(), events.StreamName(f.epoch), name) }()
		if err := f.router.WithOwner(f.ctx, first, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error { return events.Append(ctx, tx, e) }); err != nil {
			t.Fatal(err)
		}
		lost := true
		relay := events.Relay{Repository: store, Producer: "identity", Epoch: f.epoch, Publisher: ownedPublisher(func(ctx context.Context, subject, id string, body []byte) error {
			// Re-enter the SAME max-one-connection router. A held SQL transaction
			// during broker I/O would deadlock this guard before any publication.
			if err := f.router.WithOwner(ctx, first, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
				var one int
				return tx.QueryRow(ctx, `SELECT 1`).Scan(&one)
			}); err != nil {
				return err
			}
			if err := publisher.Publish(ctx, subject, id, body); err != nil {
				return err
			}
			if lost {
				lost = false
				return errors.New("fixture drops confirmed broker response")
			}
			return nil
		})}
		worked := false
		for range shards.BucketCount/64 + 2 {
			worked, err = relay.Once(f.ctx)
			if worked || err != nil {
				break
			}
		}
		if !worked || err == nil || lost {
			t.Fatal("lost broker response not exercised", worked, err)
		}
		var retained bool
		if err := f.admins[0].QueryRow(f.ctx, `SELECT dispatched_at IS NULL AND lease_token IS NULL AND attempts=1 FROM runtime.outbox WHERE event_id=$1`, e.ID).Scan(&retained); err != nil || !retained {
			t.Fatal("unconfirmed delivery discarded", err)
		}
		if _, err := f.admins[0].Exec(f.ctx, `UPDATE runtime.outbox SET available_at=now() WHERE event_id=$1`, e.ID); err != nil {
			t.Fatal(err)
		}
		for range shards.BucketCount/64 + 2 {
			worked, err = relay.Once(f.ctx)
			if worked || err != nil {
				break
			}
		}
		if !worked || err != nil {
			t.Fatal("retry not acknowledged", err)
		}
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		received := 0
		for msg := range batch.Messages() {
			received++
			if err := msg.Ack(); err != nil {
				t.Fatal(err)
			}
		}
		if batch.Error() != nil || received != 1 {
			t.Fatal("broker delivery missing", received, batch.Error())
		}
		info, err := consumer.Info(f.ctx)
		if err != nil || info.NumPending != 0 {
			t.Fatal("replay duplicated broker event", err)
		}
		var done bool
		if err := f.admins[0].QueryRow(f.ctx, `SELECT dispatched_at IS NOT NULL AND lease_token IS NULL AND attempts=2 FROM runtime.outbox WHERE event_id=$1`, e.ID).Scan(&done); err != nil || !done {
			t.Fatal("retry receipt not durable", err)
		}
	})

	t.Run("same-primary foreign owner and expired lease cannot acknowledge", func(t *testing.T) {
		appendOwnedEvent(t, f, first)
		d := claimOutbox(t, f.ctx, store)
		bad := d
		for {
			bad.OwnerID = uuid.NewString()
			b, _ := shards.OwnerBucket(bad.OwnerID)
			if f.node(b) == 0 {
				break
			}
		}
		if err := store.Acknowledge(f.ctx, bad); err == nil {
			t.Fatal("foreign owner acknowledged delivery")
		}
		if _, err := f.admins[0].Exec(f.ctx, `UPDATE runtime.outbox SET lease_until=now()-interval '1 second' WHERE event_id=$1`, d.EventID); err != nil {
			t.Fatal(err)
		}
		if err := store.Acknowledge(f.ctx, d); err == nil {
			t.Fatal("expired lease acknowledged")
		}
		next := claimOutbox(t, f.ctx, store)
		if next.EventID != d.EventID || next.Lease == d.Lease {
			t.Fatal("expired delivery not leased anew")
		}
		if err := store.Acknowledge(f.ctx, d); err == nil {
			t.Fatal("late callback acknowledged new lease")
		}
		if err := store.Acknowledge(f.ctx, next); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("fenced owner cannot be admitted to the broker", func(t *testing.T) {
		appendOwnedEvent(t, f, first)
		d := claimOutbox(t, f.ctx, store)
		bucket, _ := shards.OwnerBucket(first)
		if _, err := f.admins[0].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		if err := store.Admit(f.ctx, d); err == nil {
			t.Fatal("fenced owner admitted")
		}
		if _, err := f.admins[0].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, bucket); err != nil {
			t.Fatal(err)
		}
		if err := store.Acknowledge(f.ctx, d); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("prepare event on independent healthy primary", func(t *testing.T) { appendOwnedEvent(t, f, second) })
}

func TestIdentityOutboxWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_outbox")
	_, router := identityRouter(t, fixture)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	store, err := events.NewRoutedOutbox(router)
	if err != nil {
		t.Fatal(err)
	}
	publisher := events.JetStreamPublisher{Stream: ownedBroker(t, "identity")}
	relay := events.Relay{Repository: store, Producer: "identity", Epoch: fixture.Epoch, Publisher: publisher}
	worked := false
	started := time.Now()
	for range shards.BucketCount/64 + 2 {
		worked, err = relay.Once(ctx)
		if worked {
			break
		}
		if err != nil && !errors.Is(err, shards.ErrRouteUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	if err != nil || !worked {
		t.Fatal("healthy owner outbox blocked", worked, err)
	}
	t.Logf("Healthy B event published to real NATS in %s with A physically paused", time.Since(started))
}
