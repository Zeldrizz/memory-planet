package librarystage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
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
