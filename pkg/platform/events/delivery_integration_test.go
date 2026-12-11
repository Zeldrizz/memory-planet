//go:build integration

package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/database"
	"memoryplanet/platform/testkit"
)

func eventFixture() wire.Envelope {
	return wire.Envelope{
		ID:               uuid.NewString(),
		Type:             "memories.memory.changed.v1",
		SchemaVersion:    1,
		Producer:         "memories",
		AggregateType:    "memory",
		AggregateID:      uuid.NewString(),
		AggregateVersion: 1,
		Generation:       1,
		OwnerID:          uuid.NewString(),
		RecoveryEpoch:    uuid.NewString(),
		OccurredAt:       time.Now(),
		Data:             json.RawMessage(`{"z":1e3,"a":2}`),
	}
}

type publisherFunc func(context.Context, string, string, []byte) error

func (f publisherFunc) Publish(ctx context.Context, subject, id string, body []byte) error {
	return f(ctx, subject, id, body)
}

func TestTransactionalDeliveryAndReplay(t *testing.T) {
	pool := testkit.Database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := pool.Exec(
		ctx,
		Schema+OwnerSchema+`CREATE TABLE effects(id uuid PRIMARY KEY, count int NOT NULL);`,
	); err != nil {
		t.Fatal(err)
	}
	event := eventFixture()
	rejected := errors.New("domain mutation rejected")
	err := database.InTx(ctx, pool, func(tx pgx.Tx) error {
		if err := Append(ctx, tx, event); err != nil {
			return err
		}
		return rejected
	})
	if !errors.Is(err, rejected) {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM runtime.outbox`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatalf("rolled back outbox: %d %v", count, err)
	}
	if err := database.InTx(ctx, pool, func(tx pgx.Tx) error { return Append(ctx, tx, event) }); err != nil {
		t.Fatal(err)
	}
	closed := true
	var delivered [][]byte
	relay := Relay{
		Ready: func(context.Context) error {
			if closed {
				return errors.New("fixture epoch closed")
			}
			return nil
		},
		Pool:     pool,
		Producer: event.Producer,
		Epoch:    event.RecoveryEpoch,
		Publisher: publisherFunc(func(_ context.Context, subject, id string, b []byte) error {
			if subject != event.Subject() || id != event.ID {
				t.Error("wrong routing")
			}
			delivered = append(delivered, append([]byte(nil), b...))
			if len(delivered) == 1 {
				return errors.New("broker accepted but response lost")
			}
			return nil
		}),
	}
	if worked, err := relay.Once(ctx); worked || err == nil || len(delivered) != 0 {
		t.Fatal("closed outbox published", err)
	}
	if err := pool.QueryRow(ctx, `SELECT attempts FROM runtime.outbox WHERE event_id=$1`, event.ID).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatal("closed outbox claimed a lease", err)
	}
	closed = false
	if worked, err := relay.Once(ctx); !worked || err == nil {
		t.Fatalf("lost acknowledgement: %v %v", worked, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE runtime.outbox SET available_at=clock_timestamp()`); err != nil {
		t.Fatal(err)
	}
	if worked, err := relay.Once(ctx); !worked || err != nil {
		t.Fatalf("retry: %v %v", worked, err)
	}
	if len(delivered) != 2 || !bytes.Equal(delivered[0], delivered[1]) {
		t.Fatal("retry changed immutable payload")
	}
	if worked, err := relay.Once(ctx); worked || err != nil {
		t.Fatalf("already dispatched event published: %v %v", worked, err)
	}
	effect := func(ctx context.Context, tx pgx.Tx, e wire.Envelope) error {
		_, err := tx.Exec(
			ctx,
			`INSERT INTO effects VALUES($1,1) ON CONFLICT(id) DO UPDATE SET count=effects.count+1`,
			e.ID,
		)
		return err
	}
	failEffect := func(ctx context.Context, tx pgx.Tx, e wire.Envelope) error {
		if err := effect(ctx, tx, e); err != nil {
			return err
		}
		return rejected
	}
	if err := Apply(ctx, pool, event.RecoveryEpoch, event, failEffect); !errors.Is(err, rejected) {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM effects`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial effect committed: %d %v", count, err)
	}
	if err := Quarantine(ctx, pool, event, 3, "effect_failed"); err != nil {
		t.Fatal(err)
	}
	if err := Apply(ctx, pool, event.RecoveryEpoch, event, effect); !errors.Is(err, ErrQuarantined) {
		t.Fatalf("unapproved replay: %v", err)
	}
	if _, err := pool.Exec(
		ctx,
		`UPDATE runtime.quarantine SET replay_requested_at=clock_timestamp()`,
	); err != nil {
		t.Fatal(err)
	}
	changed := event
	changed.Data = json.RawMessage(`{"different":true}`)
	if err := Apply(
		ctx,
		pool,
		event.RecoveryEpoch,
		changed,
		effect,
	); !errors.Is(
		err,
		ErrConflictingDelivery,
	) {
		t.Fatalf("replay accepted changed payload: %v", err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); failures <- Apply(ctx, pool, event.RecoveryEpoch, event, effect) }()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := pool.QueryRow(ctx, `SELECT count FROM effects WHERE id=$1`, event.ID).
		Scan(&count); err != nil ||
		count != 1 {
		t.Fatalf("duplicate effect: %d %v", count, err)
	}
	if err := Quarantine(ctx, pool, event, 4, "effect_failed"); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM runtime.quarantine WHERE resolved_at IS NULL`).
		Scan(&count); err != nil ||
		count != 0 {
		t.Fatalf("stale quarantine after success: %d %v", count, err)
	}
	if err := Quarantine(ctx, pool, changed, 4, "effect_failed"); !errors.Is(err, ErrConflictingDelivery) {
		t.Fatalf("conflicting quarantine: %v", err)
	}
	if err := Apply(ctx, pool, uuid.NewString(), event, effect); err == nil {
		t.Fatal("stale recovery epoch accepted")
	}
}

func TestDeliveryPreservesCausalityIntoLocalTransaction(t *testing.T) {
	pool := testkit.Database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, Schema+OwnerSchema); err != nil {
		t.Fatal(err)
	}
	event := eventFixture()
	event.CorrelationID = uuid.NewString()
	err := Apply(
		ctx,
		pool,
		event.RecoveryEpoch,
		event,
		func(ctx context.Context, tx pgx.Tx, got wire.Envelope) error {
			var stored string
			if err := tx.QueryRow(ctx, "SELECT current_setting('app.correlation_id',true)").
				Scan(&stored); err != nil {
				return err
			}
			if stored != event.CorrelationID || correlation.From(ctx) != event.CorrelationID {
				t.Fatal("causality lost before durable local effect")
			}
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
}
