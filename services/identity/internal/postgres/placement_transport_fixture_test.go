//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/contracts/events"
	"memoryplanet/platform/shards"
)

type transportFixture struct {
	outgoing, incoming events.Envelope
	outbox, inbox      []byte
	rejection          [32]byte
}

func seedPlacementTransport(t *testing.T, ctx context.Context, conn *pgx.Conn, owner, deleted, workflow string) transportFixture {
	t.Helper()
	makeEvent := func(producer, aggregate, action, owner string) (events.Envelope, []byte) {
		t.Helper()
		event := events.Envelope{
			ID: uuid.NewString(), Producer: producer, AggregateType: aggregate,
			Type: producer + "." + aggregate + "." + action + ".v1", SchemaVersion: 1, AggregateID: owner, OwnerID: owner,
			AggregateVersion: 2, Generation: 1, RecoveryEpoch: uuid.NewString(),
			OccurredAt: time.Unix(1_750_000_000, 0).UTC(), Data: []byte(`{"v":1}`),
		}
		raw, err := event.Encode()
		if err != nil {
			t.Fatal(err)
		}
		return event, raw
	}
	outgoing, outbox := makeEvent("identity", "account", "provisioned", owner)
	incoming, inbox := makeEvent("memories", "owner", "changed", deleted)
	reference := sha256.Sum256(inbox)
	const subject = "legacy.invalid"
	body := []byte("{")
	rejected := sha256.Sum256(append([]byte(subject+"\x00"), body...))
	execPlacementFixture(t, ctx, conn, `INSERT INTO runtime.outbox(event_id,producer,recovery_epoch,subject,envelope)
		VALUES($1,'identity',$2,$3,$4)`, outgoing.ID, outgoing.RecoveryEpoch, outgoing.Subject(), outbox)
	execPlacementFixture(t, ctx, conn, `INSERT INTO runtime.inbox(event_id,producer,envelope_sha256)
		VALUES($1,'memories',$2)`, incoming.ID, reference[:])
	execPlacementFixture(t, ctx, conn, `INSERT INTO runtime.quarantine(event_id,producer,envelope,envelope_sha256,reason_code,attempts)
		VALUES($1,'memories',$2,$3,'fixture',1)`, incoming.ID, inbox, reference[:])
	execPlacementFixture(t, ctx, conn, `INSERT INTO runtime.rejected_messages(message_sha256,subject,body,reason_code)
		VALUES($1,$2,$3,'invalid_envelope')`, rejected[:], subject, body)
	execPlacementFixture(t, ctx, conn, `INSERT INTO app.privacy_replays(event_id,envelope_digest)
		VALUES($1,repeat('f',64))`, workflow)
	return transportFixture{outgoing: outgoing, incoming: incoming, outbox: outbox, inbox: inbox, rejection: rejected}
}

func assertPlacementTransport(t *testing.T, ctx context.Context, catalog *shards.Catalog, targets map[string]*pgx.Conn,
	f transportFixture, workflow string,
) {
	t.Helper()
	outgoing, err := catalog.Owner(f.outgoing.OwnerID)
	if err != nil {
		t.Fatal(err)
	}
	incoming, err := catalog.Owner(f.incoming.OwnerID)
	if err != nil {
		t.Fatal(err)
	}
	var pending bool
	err = targets[outgoing.ShardID].QueryRow(ctx, `SELECT envelope=$2 AND recovery_epoch=$3
		AND owner_id=$4 AND dispatched_at IS NULL FROM runtime.outbox WHERE event_id=$1`,
		f.outgoing.ID, f.outbox, f.outgoing.RecoveryEpoch, f.outgoing.OwnerID).Scan(&pending)
	if err != nil || !pending {
		t.Fatal("pending message changed bytes, owner or epoch", err)
	}
	var history bool
	err = targets[incoming.ShardID].QueryRow(ctx, `SELECT
		EXISTS(SELECT FROM runtime.inbox WHERE event_id=$1 AND owner_id=$2)
		AND EXISTS(SELECT FROM runtime.quarantine WHERE event_id=$1 AND owner_id=$2 AND envelope=$3)
		AND EXISTS(SELECT FROM app.privacy_replays WHERE event_id=$4 AND envelope_digest=repeat('f',64))`,
		f.incoming.ID, f.incoming.OwnerID, f.inbox, workflow).Scan(&history)
	if err != nil || !history {
		t.Fatal("inbox, quarantine or privacy receipt history changed", err)
	}
	rejectionBucket := int(f.rejection[0])<<4 | int(f.rejection[1])>>4
	route, _ := catalog.Bucket(rejectionBucket)
	var exists bool
	if err := targets[route.ShardID].QueryRow(ctx,
		`SELECT EXISTS(SELECT FROM runtime.rejected_messages WHERE message_sha256=$1 AND routing_bucket=$2)`,
		f.rejection[:], rejectionBucket).Scan(&exists); err != nil || !exists {
		t.Fatal("rejection moved to the wrong technical bucket", err)
	}
}
