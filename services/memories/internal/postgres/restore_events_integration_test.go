//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/attachments"
	envelope "memoryplanet/contracts/events"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/memories/migrations"
	"memoryplanet/platform/events"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/testkit"
)

func TestRestoreAttachmentEventsRetainBytesAndRequireCompleteBroker(t *testing.T) {
	ctx := t.Context()
	db := testkit.OwnedDatabase(t, "memories")
	if err := migrations.Apply(ctx, db.MigrationDSN); err != nil {
		t.Fatal(err)
	}
	writer, err := pgx.Connect(ctx, db.MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())
	if _, err := writer.Exec(ctx, "SET ROLE mp_memories_owner"); err != nil {
		t.Fatal(err)
	}
	owner := uuid.NewString()
	history := make([]envelope.Envelope, 2)
	original := make([][]byte, len(history))
	for i := range history {
		asset := uuid.NewString()
		payload, err := json.Marshal(attachments.Binding{AssetID: asset, MemoryID: uuid.NewString(), Revision: 1})
		if err != nil {
			t.Fatal(err)
		}
		history[i] = envelope.Envelope{
			ID: uuid.NewString(), Type: "memories.attachment.bound.v1", SchemaVersion: 1,
			Producer: "memories", AggregateType: "attachment", AggregateID: asset,
			AggregateVersion: 1, Generation: 1, OwnerID: owner, RecoveryEpoch: db.RecoveryEpoch,
			OccurredAt: time.Now().UTC(), Data: payload,
		}
		original[i], err = history[i].Encode()
		if err != nil {
			t.Fatal(err)
		}
		tx, err := writer.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := events.Append(ctx, tx, history[i]); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// One undelivered lease and one confirmed delivery must stay distinguishable
	// after recovery. Only the obsolete lease may be cleared.
	if _, err := writer.Exec(ctx, `UPDATE runtime.outbox SET lease_token=$2,lease_until=now()+interval '1 minute',attempts=3 WHERE event_id=$1`, history[0].ID, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Exec(ctx, `UPDATE runtime.outbox SET dispatched_at=now() WHERE event_id=$1`, history[1].ID); err != nil {
		t.Fatal(err)
	}
	before, err := events.Checkpoint(ctx, writer)
	if err != nil || before.OutboxCount != 2 || before.Pending != 1 {
		t.Fatal("original checkpoint", before, err)
	}
	conn, target := testkit.ClosedRestore(t, db, "memories")
	manifest := testkit.PrivacyManifest(t)
	if err := recovery.StartReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	if err := recovery.FinishReplay(ctx, conn, target, manifest); err != nil {
		t.Fatal(err)
	}
	var proof wire.EventRecovery
	var plan wire.BrokerPlan
	var broker wire.BrokerReceipt
	apply := func(fn func(pgx.Tx) error) {
		t.Helper()
		if err := recovery.InRestoreTx(ctx, conn, target, fn); err != nil {
			t.Fatal(err)
		}
	}
	apply(func(tx pgx.Tx) error {
		stamp, err := recovery.CurrentStamp(ctx, tx)
		if err != nil {
			return err
		}
		proof = wire.EventRecovery{Stamp: stamp, Owner: "memories", Checkpoint: before}
		plan = wire.BrokerPlan{Stamp: stamp, Checkpoints: map[string]wire.EventCheckpoint{}}
		for _, name := range []string{"identity", "memories", "media", "discovery", "archives"} {
			plan.Checkpoints[name] = wire.EventCheckpoint{
				Algorithm:    "sha256-lines-v1",
				OutboxSHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
				InboxSHA256:  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			}
		}
		plan.Checkpoints["memories"] = before
		digest, err := plan.Digest()
		if err != nil {
			return err
		}
		born := time.Now().UTC()
		broker = wire.BrokerReceipt{
			Stamp: stamp, CheckpointsSHA256: digest,
			Stream:          "MP_DOMAIN_" + strings.ReplaceAll(stamp.Epoch, "-", "_"),
			StreamCreatedAt: born, Consumer: envelope.DiscoveryConsumerName, ConsumerCreatedAt: born,
		}
		for _, sub := range envelope.ApplicationSubscriptions() {
			c := wire.BrokerConsumer{Name: sub.Name, Subject: sub.Subject(stamp.Epoch), CreatedAt: born}
			switch sub.Owner {
			case "discovery":
				broker.Consumers.Discovery = c
			case "memories":
				broker.Consumers.Memories = c
			case "media":
				broker.Consumers.Media = c
			}
		}
		return nil
	})
	for range 2 {
		apply(func(tx pgx.Tx) error {
			_, err := events.VerifyRestoreCheckpoint(ctx, tx, proof)
			return err
		})
	}
	legacy := broker
	legacy.Consumers = wire.BrokerConsumerSet{}
	if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		return events.AcknowledgeRestoreBroker(ctx, tx, proof, plan, legacy)
	}); err == nil {
		t.Fatal("incomplete broker proof was persisted")
	}
	for range 2 {
		apply(func(tx pgx.Tx) error {
			return events.AcknowledgeRestoreBroker(ctx, tx, proof, plan, broker)
		})
	}
	changed := broker
	changed.Consumers.Media.CreatedAt = changed.Consumers.Media.CreatedAt.Add(time.Second)
	if err := recovery.InRestoreTx(ctx, conn, target, func(tx pgx.Tx) error {
		return events.AcknowledgeRestoreBroker(ctx, tx, proof, plan, changed)
	}); err == nil {
		t.Fatal("a different consumer identity replaced the saved proof")
	}
	apply(func(tx pgx.Tx) error {
		return events.VerifyRestoreActivation(ctx, tx, "memories", wire.ActivationPlan{Stamp: proof.Stamp, Events: plan, Broker: broker})
	})
	after, err := events.Checkpoint(ctx, conn)
	if err != nil || after != before {
		t.Fatal("recovery altered event history or pending delivery", before, after, err)
	}
	for i, old := range history {
		var raw []byte
		var epoch, subject string
		var pending, unleased bool
		var attempts int
		if err := conn.QueryRow(ctx, `SELECT envelope,recovery_epoch::text,subject,dispatched_at IS NULL,
			lease_token IS NULL AND lease_until IS NULL,attempts FROM runtime.outbox WHERE event_id=$1`, old.ID).
			Scan(&raw, &epoch, &subject, &pending, &unleased, &attempts); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, original[i]) || epoch != db.RecoveryEpoch || subject != old.Subject() || pending != (i == 0) || !unleased {
			t.Fatal("old event was rewritten or falsely acknowledged", i)
		}
		if i == 0 && attempts != 3 {
			t.Fatal("retry evidence was erased", attempts)
		}
	}
	if runtime, err := pgx.Connect(ctx, db.RuntimeDSN); err == nil {
		runtime.Close(ctx)
		t.Fatal("transport agreement alone opened runtime access")
	}
}
