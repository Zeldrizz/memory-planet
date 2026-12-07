package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restorecli"
)

// ReadRestorePending is operator-only and runs before object/account/runtime
// reconciliation. It never claims a normal worker lease or changes intent IDs.
func ReadRestorePending(
	ctx context.Context,
	tx pgx.Tx,
	target recovery.RestoreTarget,
) (*restorecli.PendingIntent, error) {
	var p restorecli.PendingIntent
	err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,action,targets,payload_digest,envelope_hash,
  CASE WHEN octet_length(envelope)<=2097152 THEN envelope END
  FROM app.privacy_intents WHERE state='PENDING' ORDER BY created_at,id LIMIT 1`).
		Scan(&p.ID, &p.OwnerID, &p.Action, &p.Targets, &p.PayloadDigest, &p.EnvelopeHash, &p.Envelope)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var late bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_import_files WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_attachments WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_account_fences WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_economy_commands WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_runtime WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_archive_closures WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_archive_exports WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_archive_imports WHERE restore_id=$1) OR EXISTS(SELECT 1 FROM app.restore_import_memories WHERE restore_id=$1)`, target.ID).
		Scan(&late); err != nil {
		return nil, err
	}
	if late {
		return nil, errors.New("pending privacy delivery must precede owner reconciliation")
	}
	return &p, nil
}

func AckRestorePending(
	ctx context.Context,
	tx pgx.Tx,
	p restorecli.PendingIntent,
	receipt wire.Receipt,
) error {
	if receipt.ID != p.ID || receipt.Reference != p.EnvelopeHash {
		return errors.New("pending privacy acknowledgment mismatch")
	}
	result, err := tx.Exec(ctx, `UPDATE app.privacy_intents SET state='DURABLE',journal_reference=$2,
 acknowledged_at=coalesce(acknowledged_at,now()) WHERE id=$1 AND envelope_hash=$2 AND envelope=$3
 AND owner_id=$4 AND action=$5 AND payload_digest=$6 AND targets=$7::jsonb
 AND (state='PENDING' OR (state='DURABLE' AND journal_reference=$2))`,
		p.ID, receipt.Reference, p.Envelope, p.OwnerID, p.Action, p.PayloadDigest, p.Targets)
	if err != nil {
		return err
	}
	if result.RowsAffected() != 1 {
		return errors.New("pending privacy acknowledgment mismatch")
	}
	return nil
}
