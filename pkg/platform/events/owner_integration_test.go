//go:build integration

package events

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func TestTransportOwnerUpgradeRetainsUnknownInboxEvidence(t *testing.T) {
	pool := testkit.Database(t)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, Schema); err != nil {
		t.Fatal(err)
	}
	event := eventFixture()
	body, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(body)
	if _, err := pool.Exec(ctx, `INSERT INTO runtime.outbox(event_id,producer,recovery_epoch,subject,envelope) VALUES($1,$2,$3,$4,$5)`, event.ID, event.Producer, event.RecoveryEpoch, event.Subject(), body); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO runtime.inbox(producer,event_id,envelope_sha256) VALUES($1,$2,$3)`, event.Producer, event.ID, digest[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO runtime.quarantine(producer,event_id,envelope,envelope_sha256,reason_code,attempts) VALUES($1,$2,$3,$4,'effect_failed',1)`, event.Producer, event.ID, body, digest[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, OwnerSchema); err != nil {
		t.Fatal(err)
	}
	expected, _ := shards.OwnerBucket(event.OwnerID)
	for _, table := range []string{"outbox", "quarantine"} {
		var owner string
		var bucket int
		if err := pool.QueryRow(ctx, `SELECT owner_id::text,owner_bucket FROM runtime.`+table+` WHERE event_id=$1`, event.ID).Scan(&owner, &bucket); err != nil || owner != event.OwnerID || bucket != expected {
			t.Fatal("incorrect backfill", table, owner, bucket, err)
		}
	}
	var owner *string
	var saved []byte
	if err := pool.QueryRow(ctx, `SELECT owner_id::text,envelope_sha256 FROM runtime.inbox WHERE event_id=$1`, event.ID).Scan(&owner, &saved); err != nil || owner != nil || !bytes.Equal(saved, digest[:]) {
		t.Fatal("legacy marker changed or owner guessed", err)
	}
	called := false
	if err := Apply(ctx, pool, event.RecoveryEpoch, event, func(context.Context, pgx.Tx, wire.Envelope) error { called = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("duplicate domain effect repeated")
	}
	if err := pool.QueryRow(ctx, `SELECT owner_id::text FROM runtime.inbox WHERE event_id=$1`, event.ID).Scan(&owner); err != nil || owner == nil || *owner != event.OwnerID {
		t.Fatal("verified envelope did not resolve marker", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE runtime.inbox SET owner_id=$2 WHERE event_id=$1`, event.ID, uuid.NewString()); err == nil {
		t.Fatal("inbox owner could be reassigned")
	}
	if _, err := pool.Exec(ctx, `UPDATE runtime.outbox SET envelope=$2 WHERE event_id=$1`, event.ID, []byte(`{}`)); err == nil {
		t.Fatal("immutable outbox payload changed")
	}
	// An older writer can still submit a valid immutable envelope without the
	// additive owner column; the compatibility trigger binds it deterministically.
	next := event
	next.ID = uuid.NewString()
	nextBody, _ := next.Encode()
	if _, err := pool.Exec(ctx, `INSERT INTO runtime.outbox(event_id,producer,recovery_epoch,subject,envelope) VALUES($1,$2,$3,$4,$5)`, next.ID, next.Producer, next.RecoveryEpoch, next.Subject(), nextBody); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT owner_id::text FROM runtime.outbox WHERE event_id=$1`, next.ID).Scan(&owner); err != nil || owner == nil || *owner != next.OwnerID {
		t.Fatal("older writer owner binding", err)
	}
}
