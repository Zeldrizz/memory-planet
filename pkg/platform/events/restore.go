package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	envelope "memoryplanet/contracts/events"
	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// VerifyRestoreCheckpoint certifies restored immutable event history. New
// broker consumers start from an authoritative owner rebuild, never by changing
// epochs on old envelopes or falsely marking pending events as delivered.
// Opening additionally requires all domain owners' reconciliation proofs.
func VerifyRestoreCheckpoint(
	ctx context.Context,
	tx pgx.Tx,
	in wire.EventRecovery,
) (wire.EventRecovery, error) {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return in, err
	}
	if stamp != in.Stamp || !in.Checkpoint.Valid() || in.Checkpoint.Quarantined != 0 {
		return in, errors.New("invalid event recovery checkpoint")
	}
	switch in.Owner {
	case "identity", "memories", "media", "discovery", "archives":
	default:
		return in, errors.New("unknown event recovery owner")
	}
	actual, err := Checkpoint(ctx, tx)
	if err != nil {
		return in, err
	}
	if actual != in.Checkpoint {
		return in, errors.New("event checkpoint differs from authenticated backup")
	}
	var rejected bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime.rejected_messages)`).
		Scan(&rejected); err != nil {
		return in, err
	}
	if rejected {
		return in, errors.New("unreviewed rejected transport messages")
	}
	rows, err := tx.Query(
		ctx,
		`SELECT event_id::text,owner_id::text,producer,recovery_epoch::text,subject,envelope FROM runtime.outbox ORDER BY event_id`,
	)
	if err != nil {
		return in, err
	}
	for rows.Next() {
		var id, owner, producer, epoch, subject string
		var raw []byte
		if err = rows.Scan(&id, &owner, &producer, &epoch, &subject, &raw); err != nil {
			break
		}
		var e envelope.Envelope
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if len(raw) > envelope.MaxBytes || decoder.Decode(&e) != nil {
			err = errors.New("invalid restored event envelope")
			break
		}
		canonical, encodeErr := e.Encode()
		if encodeErr != nil || !bytes.Equal(raw, canonical) || e.ID != id || e.OwnerID != owner || e.Producer != producer ||
			producer != in.Owner ||
			e.RecoveryEpoch != epoch ||
			epoch == stamp.Epoch ||
			e.Subject() != subject ||
			!RestoreKnownType(producer, e.Type) {
			err = errors.New("unsupported or mismatched restored event")
			break
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return in, err
	}
	// Runtime relays already filter by current epoch. Clear only consumed old
	// lease identities; retained envelopes and delivery checkpoints stay exact.
	if _, err = tx.Exec(
		ctx,
		`UPDATE runtime.outbox SET lease_token=NULL,lease_until=NULL WHERE lease_token IS NOT NULL`,
	); err != nil {
		return in, err
	}
	tag, err := tx.Exec(
		ctx,
		`INSERT INTO runtime.restore_event_checkpoints(restore_id,record) VALUES($1,$2) ON CONFLICT(restore_id) DO UPDATE SET record=excluded.record WHERE runtime.restore_event_checkpoints.record=excluded.record`,
		stamp.RestoreID,
		in,
	)
	if err == nil && tag.RowsAffected() != 1 {
		err = errors.New("event recovery agreement changed")
	}
	return in, err
}
