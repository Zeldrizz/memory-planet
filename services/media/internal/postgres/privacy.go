package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/securetoken"
)

func privacyIntent(
	ctx context.Context,
	tx pgx.Tx,
	keys securetoken.Keyring,
	owner, action string,
	targets any,
) (string, error) {
	var generation int64
	if err := tx.QueryRow(ctx, `SELECT generation FROM app.storage_accounts WHERE owner_id=$1`, owner).
		Scan(&generation); err != nil {
		return "", err
	}
	id := uuid.NewString()
	target, err := json.Marshal(targets)
	if err != nil {
		return "", err
	}
	envelope, err := privacysink.Encrypt(keys, wire.Intent{ID: id, Producer: "media", OwnerID: owner,
		Generation: generation, Action: action, Targets: target, CreatedAt: time.Now().UTC()})
	if err != nil {
		return "", err
	}
	raw, err := envelope.Encode()
	if err != nil {
		return "", err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO app.privacy_intents
  (id,owner_id,action,targets,payload_digest,envelope,envelope_hash) VALUES($1,$2,$3,$4,$5,$6,$7)`,
		id, owner, action, target, envelope.Digest, raw, wire.HexHash(raw)); err != nil {
		return "", err
	}
	_, err = tx.Exec(
		ctx,
		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,aggregate_generation,dedupe_key,max_attempts)
  VALUES($1,'PRIVACY_JOURNAL','privacy_intent',$2,$3,$4,2147483647)`,
		owner,
		id,
		generation,
		"privacy:"+id,
	)
	return id, err
}

func (s *Store) JournalEnvelope(ctx context.Context, job jobs.Job) ([]byte, error) {
	var raw []byte
	var hash string
	err := s.Pool.QueryRow(ctx, `SELECT p.envelope,p.envelope_hash FROM app.privacy_intents p JOIN app.jobs j ON j.aggregate_id=p.id
  WHERE j.id=$1 AND j.owner_id=$2 AND j.aggregate_generation=$3 AND j.lease_token=$4
  AND j.state='RUNNING' AND j.lease_until>clock_timestamp()
  AND p.owner_id=j.owner_id AND j.kind='PRIVACY_JOURNAL' AND j.aggregate_type='privacy_intent' AND j.aggregate_id=$5`,
		job.ID, job.OwnerID, job.Generation, job.LeaseToken, job.AggregateID).
		Scan(&raw, &hash)
	if err != nil {
		return nil, Translate(err)
	}
	if !validJournalPayload(raw, job.AggregateID, hash) {
		return nil, fault.New("state_conflict")
	}
	return raw, nil
}

// A receipt is for the exact persisted bytes, not a fresh encryption of the
// same intent. Only canonical service-qualified envelopes can be delivered.
func validJournalPayload(raw []byte, id, hash string) bool {
	var envelope wire.Envelope
	if wire.HexHash(raw) != hash || json.Unmarshal(raw, &envelope) != nil || envelope.ID != id ||
		envelope.Producer != "media" || envelope.SchemaVersion != 2 {
		return false
	}
	canonical, err := envelope.Encode()
	return err == nil && bytes.Equal(canonical, raw)
}

func (s *Store) AcknowledgePrivacy(ctx context.Context, job jobs.Job, receipt wire.Receipt) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var valid bool
		if err := tx.QueryRow(ctx, `SELECT kind='PRIVACY_JOURNAL' AND state='RUNNING' AND lease_token=$2
   AND aggregate_generation=$3 AND aggregate_id=$4 AND owner_id=$5 AND lease_until>clock_timestamp()
   FROM app.jobs WHERE id=$1 FOR UPDATE`, job.ID, job.LeaseToken, job.Generation, receipt.ID, job.OwnerID).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			return fault.New("state_conflict")
		}
		var raw []byte
		var hash string
		if err := tx.QueryRow(ctx, `SELECT envelope,envelope_hash FROM app.privacy_intents
            WHERE id=$1 AND owner_id=$2 FOR UPDATE`, receipt.ID, job.OwnerID).Scan(&raw, &hash); err != nil {
			return err
		}
		if receipt.Reference != hash || !validJournalPayload(raw, receipt.ID, hash) {
			return fault.New("state_conflict")
		}
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.privacy_intents SET state='DURABLE',journal_reference=$2,acknowledged_at=now()
   WHERE id=$1 AND owner_id=$3 AND envelope_hash=$2`,
			receipt.ID,
			receipt.Reference,
			job.OwnerID,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fault.New("state_conflict")
		}
		return nil
	})
}

func (s *Store) PrivacyOperation(ctx context.Context, actor, id string) (map[string]any, error) {
	var state string
	if err := s.Pool.QueryRow(ctx, `SELECT state FROM app.privacy_intents WHERE owner_id=$1 AND id=$2`, actor, id).
		Scan(&state); err != nil {
		return nil, Translate(err)
	}
	if state == "PENDING" {
		state = "APPLIED_PENDING_JOURNAL"
	}
	return map[string]any{"operation_id": id, "owner": "media", "privacy_state": state, "effective": true}, nil
}
