package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

const purgedMemoryFields = `state='PURGED',state_before_trash=NULL,title='',body_markdown='',
  approved_location=NULL,location_source=NULL,location_accuracy_m=NULL,place_label=NULL,place_provider=NULL,
  place_provider_reference=NULL,capture_local=NULL,capture_utc=NULL,capture_timezone=NULL,capture_offset_minutes=NULL,
  capture_timezone_status='NOT_SET',capture_precision='UNKNOWN',capture_source=NULL,
  lifecycle_generation=lifecycle_generation+1,version=version+1,purged_at=now(),updated_at=now()`

// A backup can predate the local intent. Retain the already verified record
// with its original receipt so the ordinary finalizer can use the same proof.
func retainReplayedMemoryPurge(ctx context.Context, tx pgx.Tx, event privacysink.Verified) error {
	intent := event.Intent
	var envelope wire.Envelope
	if err := json.Unmarshal(event.RawEnvelope, &envelope); err != nil ||
		envelope.Validate() != nil || envelope.ID != intent.ID ||
		event.Receipt.ID != intent.ID || wire.HexHash(event.RawEnvelope) != event.Receipt.Reference {
		return errors.New("invalid verified memory purge receipt")
	}
	_, err := tx.Exec(ctx, `
        INSERT INTO app.privacy_intents
          (id,owner_id,action,targets,payload_digest,envelope,envelope_hash,state,journal_reference,created_at,acknowledged_at)
        VALUES($1,$2,'MEMORY_PURGE',$3,$4,$5,$6,'DURABLE',$6,$7,now())`,
		intent.ID, intent.OwnerID, intent.Targets, envelope.Digest, event.RawEnvelope, event.Receipt.Reference, intent.CreatedAt)
	return err
}
