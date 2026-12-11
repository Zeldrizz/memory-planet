package placementcheck

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/events"
	"memoryplanet/platform/events"
	"memoryplanet/platform/shards"
)

var outboxHistory = runtimeTable("outbox", "event_id", `
	event_id producer recovery_epoch subject envelope created_at available_at lease_token lease_until
	attempts dispatched_at owner_id`)
var quarantineHistory = runtimeTable("quarantine", "producer event_id", `
	producer event_id envelope envelope_sha256 reason_code attempts created_at replay_requested_at resolved_at owner_id`)
var inboxHistory = runtimeTable("inbox", "producer event_id", `
	producer event_id envelope_sha256 applied_at owner_id`)
var rejectedHistory = func() importTable {
	t := runtimeTable("rejected_messages", "message_sha256", "message_sha256 subject body reason_code created_at")
	t.bucket = true
	t.projection = `SELECT CASE WHEN r.message_sha256=sha256(convert_to(r.subject,'UTF8')||decode('00','hex')||r.body)
		THEN encode(r.message_sha256,'hex') ELSE '' END,to_jsonb(r)
		FROM runtime.rejected_messages AS r`
	return t
}()
var ErrUnboundPrivacyReplay = errors.New("historical privacy replay marker has no matching durable local intent; journal reconciliation required")

var privacyReplayHistory = func() importTable {
	t := table("privacy_replays", "", "event_id", "event_id envelope_digest applied_at")
	// The receipt attaches to an owner only through the durable intent that
	// was committed with that restriction. Other markers need journal proof.
	t.projection = `SELECT coalesce(i.owner_id::text,''),to_jsonb(p)
		FROM app.privacy_replays AS p
		LEFT JOIN app.privacy_intents AS i ON i.id=p.event_id
			AND i.state='DURABLE' AND i.journal_reference=p.envelope_digest
			AND p.envelope_digest ~ '^[0-9a-f]{64}$'`
	return t
}()

func runtimeTable(name, key, columns string) importTable {
	t := table(name, "", key, columns)
	t.schema = "runtime"
	return t
}

func stageTransport(ctx context.Context, source pgx.Tx, catalog *shards.Catalog,
	primaries map[string]stagingPrimary, counts map[string]uint64, inboxEvidence io.Reader,
) error {
	var proof *bufio.Scanner
	if inboxEvidence != nil {
		proof = bufio.NewScanner(inboxEvidence)
		proof.Buffer(make([]byte, 4096), wire.MaxBytes+2)
	}
	for _, spec := range []struct {
		table    importTable
		copyRows func(context.Context, pgx.Tx, *shards.Catalog, *batchWriter) error
	}{
		{outboxHistory, stageOutbox},
		{quarantineHistory, stageQuarantine},
		{inboxHistory, func(ctx context.Context, source pgx.Tx, catalog *shards.Catalog, writer *batchWriter) error {
			return stageInbox(ctx, source, catalog, writer, proof)
		}},
		{rejectedHistory, stageAccounts},
		{privacyReplayHistory, stageAccounts},
	} {
		writer := stagingWriter(spec.table, primaries)
		if err := spec.copyRows(ctx, source, catalog, writer); err != nil {
			return err
		}
		n, err := writer.finish(ctx)
		if err != nil {
			return err
		}
		counts[spec.table.name] = n
	}
	return nil
}

func stageOutbox(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, writer *batchWriter) error {
	rows, err := tx.Query(ctx, `SELECT o.event_id::text,o.producer,o.recovery_epoch::text,o.subject,
		coalesce(to_jsonb(o)->>'owner_id',''),o.envelope,to_jsonb(o) FROM runtime.outbox AS o`)
	if err != nil {
		return errors.New("source outbox unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var id, producer, epoch, subject, owner string
		var envelope, row []byte
		if err := rows.Scan(&id, &producer, &epoch, &subject, &owner, &envelope, &row); err != nil {
			return errors.New("invalid source outbox row")
		}
		event, err := historicalEnvelope(envelope, producer, id)
		if err != nil || producer != "identity" || epoch != event.RecoveryEpoch || subject != event.Subject() ||
			epoch == catalog.Epoch() || owner != "" && owner != event.OwnerID {
			return errors.New("source outbox envelope disagrees with its identity or epoch")
		}
		if err := stageOwnedTransport(ctx, catalog, writer, event.OwnerID, row); err != nil {
			return err
		}
	}
	return transportScan(rows, "outbox")
}

func stageQuarantine(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, writer *batchWriter) error {
	rows, err := tx.Query(ctx, `SELECT q.event_id::text,q.producer,coalesce(to_jsonb(q)->>'owner_id',''),
		q.envelope,q.envelope_sha256,to_jsonb(q) FROM runtime.quarantine AS q`)
	if err != nil {
		return errors.New("source quarantine unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var id, producer, owner string
		var envelope, reference, row []byte
		if err := rows.Scan(&id, &producer, &owner, &envelope, &reference, &row); err != nil {
			return errors.New("invalid source quarantine row")
		}
		event, err := historicalEnvelope(envelope, producer, id)
		hash := sha256.Sum256(envelope)
		if err != nil || !bytes.Equal(reference, hash[:]) || owner != "" && owner != event.OwnerID {
			return errors.New("source quarantine envelope differs from its receipt")
		}
		if err := stageOwnedTransport(ctx, catalog, writer, event.OwnerID, row); err != nil {
			return err
		}
	}
	return transportScan(rows, "quarantine")
}

func stageInbox(ctx context.Context, tx pgx.Tx, catalog *shards.Catalog, writer *batchWriter, proof *bufio.Scanner) error {
	rows, err := tx.Query(ctx, `SELECT i.event_id::text,i.producer,coalesce(to_jsonb(i)->>'owner_id',''),
		i.envelope_sha256,to_jsonb(i) FROM runtime.inbox AS i ORDER BY i.producer COLLATE "C",i.event_id`)
	if err != nil {
		return errors.New("source inbox unavailable")
	}
	defer rows.Close()
	for rows.Next() {
		var id, producer, owner string
		var reference, row []byte
		if err := rows.Scan(&id, &producer, &owner, &reference, &row); err != nil {
			return errors.New("invalid source inbox marker")
		}
		if owner == "" {
			if proof == nil || !proof.Scan() {
				return errors.New("an original envelope is required for every ownerless inbox marker")
			}
			envelope := proof.Bytes()
			event, err := historicalEnvelope(envelope, producer, id)
			hash := sha256.Sum256(envelope)
			if err != nil || !bytes.Equal(reference, hash[:]) {
				return errors.New("inbox envelope does not match the retained marker")
			}
			owner = event.OwnerID
		}
		if err := stageOwnedTransport(ctx, catalog, writer, owner, row); err != nil {
			return err
		}
	}
	if err := transportScan(rows, "inbox"); err != nil {
		return err
	}
	if proof != nil && (proof.Scan() || proof.Err() != nil) {
		return errors.New("unused or unreadable inbox evidence")
	}
	return nil
}

func historicalEnvelope(raw []byte, producer, id string) (wire.Envelope, error) {
	var event wire.Envelope
	if len(raw) > wire.MaxBytes || json.Unmarshal(raw, &event) != nil {
		return event, errors.New("invalid historical envelope")
	}
	canonical, err := event.Encode()
	if err != nil || !bytes.Equal(raw, canonical) || event.ID != id || event.Producer != producer ||
		!events.RestoreKnownType(event.Producer, event.Type) {
		return event, errors.New("invalid historical envelope binding")
	}
	return event, nil
}

func stageOwnedTransport(ctx context.Context, catalog *shards.Catalog, writer *batchWriter, owner string, raw []byte) error {
	route, err := catalog.Owner(owner)
	if err != nil {
		return errors.New("historical event owner is invalid")
	}
	var row map[string]json.RawMessage
	if json.Unmarshal(raw, &row) != nil || row == nil {
		return errors.New("invalid historical event row")
	}
	row["owner_id"], _ = json.Marshal(owner)
	raw, err = json.Marshal(row)
	if err != nil {
		return errors.New("cannot encode historical event row")
	}
	return writer.add(ctx, route.ShardID, raw)
}

func transportScan(rows pgx.Rows, name string) error {
	if rows.Err() != nil {
		return fmt.Errorf("source %s scan did not complete", name)
	}
	return nil
}
