//go:build integration

package events

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/testkit"
)

func brokerClient(t *testing.T, directory, workload string) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	path := filepath.Join(directory, "pki", workload)
	config, err := identitytls.Client(
		identitytls.Files{
			Certificate: filepath.Join(path, "cert.pem"),
			Key:         filepath.Join(path, "key.pem"),
			CA:          filepath.Join(path, "ca.pem"),
		},
		"nats",
	)
	if err != nil {
		t.Fatal(err)
	}
	connection, js, err := Connect(
		testkit.Endpoint(t, "MP_TEST_NATS_URL", "tls").String(),
		nats.Secure(config),
		nats.CustomInboxPrefix("_INBOX."+workload),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, _ error) {}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(connection.Close)
	return connection, js
}

func TestBrokerScopedDeliveryAndDurableEffect(t *testing.T) {
	directory := os.Getenv("MP_FIXTURE_DIR")
	if directory == "" {
		t.Skip("MP_FIXTURE_DIR required for isolated broker fixture")
	}
	data, err := os.ReadFile(filepath.Join(directory, "bootstrap.json"))
	if err != nil {
		t.Fatal("read fixture metadata")
	}
	var metadata struct {
		Epoch string `json:"recovery_epoch"`
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		t.Fatal("decode fixture metadata")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, admin := brokerClient(t, directory, "operator")
	// Observe a dedicated consumer: pulling the deployed Memories durable
	// races its live worker and steals messages from the application.
	name := "test_" + uuid.NewString()
	consumer, err := admin.CreateConsumer(ctx, StreamName(metadata.Epoch), jetstream.ConsumerConfig{
		Name: name, Durable: name, FilterSubject: "mp." + metadata.Epoch + ".media.asset.ready.v1",
		DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckExplicitPolicy,
		AckWait: 5 * time.Second, MaxDeliver: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := admin.DeleteConsumer(cleanup, StreamName(metadata.Epoch), name); err != nil {
			t.Error(err)
		}
	})
	_, media := brokerClient(t, directory, "media")
	_, memories := brokerClient(t, directory, "memories")
	event := eventFixture()
	event.Producer = "media"
	event.AggregateType = "asset"
	event.Type = "media.asset.ready.v1"
	event.RecoveryEpoch = metadata.Epoch
	body, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if err := (JetStreamPublisher{Stream: media}).Publish(ctx, event.Subject(), event.ID, body); err != nil {
		t.Fatal(err)
	}
	denied, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	if err := (JetStreamPublisher{Stream: memories}).Publish(
		denied,
		event.Subject(),
		event.ID,
		body,
	); err == nil {
		t.Fatal("service published another owner's event")
	}
	if _, err := memories.Consumer(ctx, StreamName(metadata.Epoch), "memories-media-events-v1"); err != nil {
		t.Fatal("runtime cannot inspect its own consumer", err)
	}
	pool := testkit.Database(t)
	if _, err := pool.Exec(ctx, Schema+OwnerSchema+`CREATE TABLE effects(id uuid PRIMARY KEY);`); err != nil {
		t.Fatal(err)
	}
	process := Consumer{
		Store: LocalInbox{Pool: pool, Check: func(context.Context) error { return nil }},
		Epoch: metadata.Epoch,
		Effect: func(ctx context.Context, tx pgx.Tx, e wire.Envelope) error {
			_, err := tx.Exec(ctx, `INSERT INTO effects VALUES($1)`, e.ID)
			return err
		},
	}
	matched := false
	for range 10 {
		batch, err := consumer.Fetch(1, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for message := range batch.Messages() {
			if err := process.Process(ctx, message); err != nil {
				t.Fatal(err)
			}
			var received wire.Envelope
			if json.Unmarshal(message.Data(), &received) == nil && received.ID == event.ID {
				matched = true
			}
		}
		if matched {
			break
		}
	}
	if !matched {
		t.Fatal("published message not delivered")
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM effects WHERE id=$1`, event.ID).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatalf("durable effect missing: %d %v", count, err)
	}
	deniedCreate, cancelCreate := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelCreate()
	if _, err := memories.CreateOrUpdateStream(
		deniedCreate,
		jetstream.StreamConfig{Name: "UNAUTHORIZED"},
	); err == nil {
		t.Fatal("runtime created stream")
	}
}
