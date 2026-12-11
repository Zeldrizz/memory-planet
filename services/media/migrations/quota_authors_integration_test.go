//go:build integration

package migrations

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/administration"
	envelope "memoryplanet/contracts/events"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/platform/events"
	"memoryplanet/platform/fault"
	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/testkit"
)

func TestQuotaAuthorUpgradeRequiresRetainedProofOrAuthenticatedReplay(t *testing.T) {
	for _, tc := range []struct {
		name   string
		owners bool
	}{{"legacy transport", false}, {"owned transport", true}} {
		t.Run(tc.name, func(t *testing.T) { testQuotaAuthorUpgrade(t, tc.owners) })
	}
}

func testQuotaAuthorUpgrade(t *testing.T, transportOwners bool) {
	ctx := context.Background()
	cfg := testkit.OwnedDatabase(t, "media")
	steps := []migration.Migration{{Name: "000000_transport.sql", SQL: events.Schema}}
	entries, err := files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() >= "900001_quota_command_authors.sql" {
			continue
		}
		raw, err := files.ReadFile(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, migration.Migration{Name: entry.Name(), SQL: string(raw)})
	}
	if transportOwners {
		steps = append(steps, migration.Migration{Name: "910000_transport_owners.sql", SQL: events.OwnerSchema})
	}
	if err := migration.Apply(ctx, cfg.MigrationDSN, "media", steps); err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, cfg.RuntimeDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	store := &postgres.Store{Pool: db, Epoch: cfg.RecoveryEpoch}
	actor := uuid.NewString()
	hash := sha256.Sum256([]byte("retained immutable admission"))
	var commands []string
	for range 4 {
		id := uuid.NewString()
		commands = append(commands, id)
		previous, current := int64(1<<30), int64(2<<30)
		raw, err := json.Marshal(wire.Receipt{CommandID: id, BindingHash: hash[:], PreviousLimitBytes: &previous, LimitBytes: &current})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO app.quota_commands(id,binding_hash,receipt,recovery_epoch) VALUES($1,$2,$3,$4)`, id, hash[:], raw, cfg.RecoveryEpoch); err != nil {
			t.Fatal(err)
		}
	}
	appendOldEvent := func(id, author string, valid bool) {
		t.Helper()
		event := envelope.Envelope{ID: uuid.NewString(), Producer: "media", Type: "media.quota_command.completed.v1", SchemaVersion: 1, AggregateType: "quota_command", AggregateID: id, AggregateVersion: 1, OwnerID: author, Generation: 1, RecoveryEpoch: cfg.RecoveryEpoch, OccurredAt: time.Now(), CorrelationID: uuid.NewString(), Data: []byte(`{}`)}
		raw, err := event.Encode()
		if err != nil {
			t.Fatal(err)
		}
		eventID := event.ID
		if !valid {
			eventID = uuid.NewString()
		}
		if _, err := db.Exec(ctx, `INSERT INTO runtime.outbox(event_id,producer,recovery_epoch,subject,envelope) VALUES($1,$2,$3,$4,$5)`, eventID, event.Producer, event.RecoveryEpoch, event.Subject(), raw); err != nil {
			t.Fatal(err)
		}
	}
	appendOldEvent(commands[0], actor, true)
	// commands[1] has no retained event. commands[2] is ambiguous.
	appendOldEvent(commands[2], actor, true)
	appendOldEvent(commands[2], uuid.NewString(), true)
	// A relational ID that disagrees with its body cannot supply provenance.
	appendOldEvent(commands[3], actor, false)
	for range 2 {
		if err := Apply(ctx, cfg.MigrationDSN); err != nil {
			t.Fatal(err)
		}
	}
	for index, id := range commands {
		var author *string
		if err := db.QueryRow(ctx, `SELECT actor_id::text FROM app.quota_commands WHERE id=$1`, id).Scan(&author); err != nil {
			t.Fatal(err)
		}
		if index == 0 {
			if author == nil || *author != actor {
				t.Fatal("retained verified author lost")
			}
			ref, receipt, err := store.QuotaDelivery(ctx, id)
			if err != nil || ref.ActorID != actor || receipt.CommandID != id {
				t.Fatal("upgraded receipt not routable", err)
			}
		} else {
			if author != nil {
				t.Fatal("author guessed without unique verified provenance")
			}
			ref, receipt, err := store.QuotaDelivery(ctx, id)
			if fault.Code(err) != "state_conflict" || ref.ActorID != "" || ref.BindingHash != nil || receipt.CommandID != "" {
				t.Fatal("unresolved delivery escaped", err)
			}
		}
	}
	id := commands[1]
	admission := wire.Admission{ID: id, BindingHash: hash[:], State: "SUCCEEDED", Command: wire.Command{ActorID: actor, Action: "quota.default", ExpectedVersion: 1, Change: wire.Change{LimitBytes: 1 << 30}}}
	if receipt, err := store.ApplyQuota(ctx, admission, nil); err != nil || receipt.CommandID != id {
		t.Fatal("verified old replay lost immutable receipt", err)
	}
	ref, _, err := store.QuotaDelivery(ctx, id)
	if err != nil || ref.ActorID != actor {
		t.Fatal("verified replay did not resolve author", err)
	}
	for _, update := range []string{
		`UPDATE app.quota_commands SET actor_id=gen_random_uuid() WHERE id=$1`,
		`UPDATE app.quota_commands SET binding_hash=decode(repeat('00',32),'hex') WHERE id=$1`,
		`UPDATE app.quota_commands SET receipt='{}'::jsonb WHERE id=$1`,
	} {
		if _, err := db.Exec(ctx, update, id); err == nil {
			t.Fatal("runtime rewrote command identity")
		}
	}
	if _, err := db.Exec(ctx, `INSERT INTO app.quota_commands(id,binding_hash,receipt,recovery_epoch) VALUES($1,$2,'{}',$3)`, uuid.NewString(), hash[:], cfg.RecoveryEpoch); err == nil {
		t.Fatal("new unattributed receipt admitted")
	}
}
