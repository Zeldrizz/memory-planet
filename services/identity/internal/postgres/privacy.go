package postgres

import (
	"context"
	"encoding/json"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/securetoken"
	"time"
)

func privacyIntent(
	ctx context.Context,
	tx pgx.Tx,
	keys securetoken.Keyring,
	owner, action string,
	generation int64,
	targets any,
) (string, error) {
	id := uuid.NewString()
	target, err := json.Marshal(targets)
	if err != nil {
		return "", err
	}
	envelope, err := privacysink.Encrypt(keys, wire.Intent{ID: id, Producer: "identity", OwnerID: owner,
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
	err := s.Pool.QueryRow(ctx, `SELECT p.envelope FROM app.privacy_intents p JOIN app.jobs j ON j.aggregate_id=p.id
  WHERE j.id=$1 AND j.owner_id=$2 AND p.owner_id=j.owner_id
  AND j.kind='PRIVACY_JOURNAL' AND j.aggregate_type='privacy_intent'
  AND j.aggregate_generation=$3 AND j.lease_token=$4
  AND j.state='RUNNING' AND j.lease_until>clock_timestamp()`,
		job.ID, job.OwnerID, job.Generation, job.LeaseToken).
		Scan(&raw)
	if err != nil {
		return nil, Translate(err)
	}
	if len(raw) == 0 {
		return nil, fault.New("state_conflict")
	}
	return raw, nil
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
		_, err = tx.Exec(
			ctx,
			`UPDATE app.idempotency_records SET state='SUCCEEDED',expires_at=greatest(expires_at,now()+interval '24 hours')
   WHERE actor_id=$1 AND safe_result->>'operation_id'=$2`,
			job.OwnerID,
			receipt.ID,
		)
		return err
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
	return map[string]any{"operation_id": id, "owner": "identity", "privacy_state": state, "effective": true}, nil
}
