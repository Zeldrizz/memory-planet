package librarystage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/shardstage"
)

// The encrypted bytes are matched against their journal reference. The
// transfer does not re-encrypt an envelope or invent a new receipt.
func checkPrivacy(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `
SELECT p.id::text, p.state, p.payload_digest, coalesce(p.envelope_hash,''),
       coalesce(p.journal_reference,''), p.envelope, p.acknowledged_at IS NOT NULL,
       (SELECT count(*) FROM app.jobs j
        WHERE j.kind='PRIVACY_JOURNAL' AND j.aggregate_type='privacy_intent' AND j.aggregate_id=p.id
          AND (j.owner_id=p.owner_id OR j.owner_id IS NULL)
          AND j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count<j.max_attempts)
FROM app.privacy_intents p ORDER BY p.id`)
	if err != nil {
		return errors.New("cannot inspect historical privacy intents")
	}
	defer rows.Close()
	for rows.Next() {
		var id, state, digest, envelopeHash, reference string
		var raw []byte
		var acknowledged bool
		var activeJobs int64
		if err := rows.Scan(&id, &state, &digest, &envelopeHash, &reference, &raw, &acknowledged, &activeJobs); err != nil {
			return errors.New("invalid historical privacy intent")
		}
		var envelope wire.Envelope
		if json.Unmarshal(raw, &envelope) != nil || envelope.Validate() != nil ||
			envelope.ID != id || envelope.Digest != digest || wire.HexHash(raw) != envelopeHash ||
			(envelope.SchemaVersion == 2 && envelope.Producer != "memories") {
			return fmt.Errorf("privacy intent %s has no matching encrypted envelope", id)
		}
		if state == "DURABLE" && (!acknowledged || reference != envelopeHash) {
			return fmt.Errorf("privacy intent %s has no matching durable receipt", id)
		}
		if state == "PENDING" && (acknowledged || reference != "" || envelope.SchemaVersion != 2 || activeJobs != 1) {
			return fmt.Errorf("privacy intent %s has no reproducible pending journal job", id)
		}
	}
	if err := rows.Err(); err != nil {
		return errors.New("historical privacy scan did not complete")
	}
	return nil
}

func checkPrivacyJobs(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	err := tx.QueryRow(ctx, `
SELECT EXISTS (
    SELECT FROM app.jobs j LEFT JOIN app.privacy_intents p ON p.id=j.aggregate_id
    WHERE j.kind='PRIVACY_JOURNAL' AND (
        p.id IS NULL OR j.aggregate_type<>'privacy_intent'
        OR (j.owner_id IS NOT NULL AND j.owner_id<>p.owner_id)
        OR (j.state IN ('PENDING','RUNNING','RETRY_WAIT') AND j.attempt_count>=j.max_attempts)
        OR (j.state='RUNNING' AND (j.lease_token IS NULL OR j.lease_until IS NULL OR NOT EXISTS (
            SELECT FROM app.job_attempts a WHERE a.job_id=j.id AND a.attempt_no=j.attempt_count
              AND a.lease_token=j.lease_token AND a.finished_at IS NULL
        )))
    )
) OR EXISTS (
    SELECT FROM app.job_attempts a JOIN app.jobs j ON j.id=a.job_id
    WHERE j.kind='PRIVACY_JOURNAL' AND a.finished_at IS NULL
      AND (j.state<>'RUNNING' OR a.lease_token IS DISTINCT FROM j.lease_token OR a.attempt_no<>j.attempt_count)
)`).Scan(&invalid)
	if err != nil {
		return errors.New("cannot inspect historical privacy job ownership")
	}
	if invalid {
		return errors.New("historical privacy queue contains unbound or exhausted jobs")
	}
	return nil
}

func privacyJobs() shardstage.Projection {
	t := table("jobs", "id", `
		id owner_id kind aggregate_type aggregate_id aggregate_generation dedupe_key
		payload_version payload sensitive_payload_encrypted sensitive_payload_key_id
		state attempt_count max_attempts available_at lease_token lease_until heartbeat_at
		last_error_code created_at updated_at correlation_id`)
	return shardstage.Projection{Table: t, Source: `SELECT ` + shardstage.Destination("p.owner_id") + `,
		to_jsonb(j) || jsonb_build_object(
			'owner_id',p.owner_id,'lease_token',NULL,'lease_until',NULL,'heartbeat_at',NULL,
			'state',CASE WHEN j.state='RUNNING' THEN 'RETRY_WAIT' ELSE j.state END
		)
		FROM app.jobs j JOIN app.privacy_intents p ON p.id=j.aggregate_id
		WHERE j.kind='PRIVACY_JOURNAL'`}
}

func privacyAttempts() shardstage.Projection {
	t := table("job_attempts", "id",
		"id job_id attempt_no lease_token worker_role started_at finished_at outcome error_code")
	return shardstage.Projection{Table: t, Source: `SELECT ` + shardstage.Destination("p.owner_id") + `,
		to_jsonb(a) || CASE WHEN a.finished_at IS NULL THEN jsonb_build_object(
			'finished_at',greatest(j.updated_at,a.started_at),'outcome','RETRY_WAIT','error_code','migration_interrupted'
		) ELSE '{}'::jsonb END
		FROM app.job_attempts a JOIN app.jobs j ON j.id=a.job_id AND j.kind='PRIVACY_JOURNAL'
		JOIN app.privacy_intents p ON p.id=j.aggregate_id`}
}
