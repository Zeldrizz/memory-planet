package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
)

// ReplayRestriction is reachable only through the offline operator restore
// process. Identity owns authentication and deletion orchestration, not content.
func ReplayRestriction(ctx context.Context, tx pgx.Tx, event privacysink.Verified, _ wire.Restriction) error {
	i := event.Intent
	if i.Action != "ACCOUNT_DELETE" || i.Producer == "memories" {
		return nil
	}
	var generation int64
	err := tx.QueryRow(ctx, `UPDATE app.users SET state=CASE WHEN state='DELETED' THEN state ELSE 'DELETING' END,
  auth_version=auth_version+CASE WHEN state IN ('DELETING','DELETED') THEN 0 ELSE 1 END,
  generation=greatest(generation+CASE WHEN state IN ('DELETING','DELETED') THEN 0 ELSE 1 END,$2),
  version=version+CASE WHEN state IN ('DELETING','DELETED') THEN 0 ELSE 1 END,updated_at=now()
  WHERE id=$1 RETURNING generation`, i.OwnerID, i.Generation).
		Scan(&generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, sql := range []string{
		`UPDATE app.sessions SET revoked_at=coalesce(revoked_at,now()) WHERE user_id=$1`,
		`UPDATE app.email_tokens SET invalidated_at=coalesce(invalidated_at,now()) WHERE user_id=$1`,
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,
   sensitive_payload_encrypted=NULL,sensitive_payload_key_id=NULL WHERE owner_id=$1 AND kind='MAIL'
   AND state IN ('PENDING','RETRY_WAIT','RUNNING','FAILED')`,
		`UPDATE app.account_provisioning SET state='CANCELLED',lease_token=NULL,lease_until=NULL
   WHERE owner_id=$1 AND state='PENDING'`,
	} {
		if _, err = tx.Exec(ctx, sql, i.OwnerID); err != nil {
			return err
		}
	}
	var envelope wire.Envelope
	if json.Unmarshal(event.RawEnvelope, &envelope) != nil || envelope.ID != i.ID ||
		wire.HexHash(event.RawEnvelope) != event.Receipt.Reference {
		return errors.New("recovery needs verified identity envelope")
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.privacy_intents(id,owner_id,action,targets,payload_digest,
  state,journal_reference,envelope,envelope_hash,created_at,acknowledged_at)
  VALUES($1,$2,$3,$4,$5,'DURABLE',$6,$7,$6,$8,now()) ON CONFLICT(id) DO NOTHING`,
		i.ID,
		i.OwnerID,
		i.Action,
		i.Targets,
		envelope.Digest,
		event.Receipt.Reference,
		[]byte(event.RawEnvelope),
		i.CreatedAt,
	); err != nil {
		return err
	}
	var workflow string
	if err = tx.QueryRow(ctx, `INSERT INTO app.account_deletions(id,owner_id,generation,recovery_epoch)
  SELECT $1,$2,$3,restore_epoch FROM runtime.recovery_barrier WHERE singleton
  ON CONFLICT(owner_id) DO UPDATE SET generation=greatest(app.account_deletions.generation,excluded.generation),
  recovery_epoch=excluded.recovery_epoch,lease_token=NULL,lease_until=NULL
  RETURNING id::text`, i.ID, i.OwnerID, generation).Scan(&workflow); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO app.account_deletion_participants(workflow_id,participant)
  SELECT $1,unnest(ARRAY['memories','media','archives','discovery']) ON CONFLICT DO NOTHING`, workflow)
	return err
}

// ReconcileRestoreCredentials is specific to disaster recovery. Normal service
// migration deliberately preserves active browser sessions.
func ReconcileRestoreCredentials(ctx context.Context, tx pgx.Tx) error {
	var epoch string
	if err := tx.QueryRow(ctx, `SELECT restore_epoch::text FROM runtime.recovery_barrier
 WHERE singleton AND phase='RESTORING' AND restore_id::text=current_setting('memoryplanet.restore_id',true)`).Scan(&epoch); err != nil {
		return err
	}
	if _, err := tx.Exec(
		ctx,
		`UPDATE app.runtime_control SET restore_required=true,recovery_epoch=$1,updated_at=now() WHERE singleton`,
		epoch,
	); err != nil {
		return err
	}
	for _, sql := range []string{
		`UPDATE app.sessions SET revoked_at=coalesce(revoked_at,now())`,
		`UPDATE app.email_tokens SET invalidated_at=coalesce(invalidated_at,now())`,
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,
   sensitive_payload_encrypted=NULL,sensitive_payload_key_id=NULL WHERE kind='MAIL'
   AND state IN ('PENDING','RETRY_WAIT','RUNNING','FAILED')`,
	} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			return err
		}
	}
	return nil
}
