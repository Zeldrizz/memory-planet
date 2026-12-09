package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/economy"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

func (s *Store) RetainedForDeletion(
	ctx context.Context,
	claim storage.DeleteClaim,
) ([]economy.Copy, bool, error) {
	var copies []economy.Copy
	required := false
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var id string
		if err := tx.QueryRow(ctx, `SELECT id::text FROM app.blob_objects WHERE id=$1 AND owner_id=$2 AND object_key=$3
            AND delete_claim=$4 AND recovery_epoch=$5 AND state IN ('DELETE_CLAIMED','DELETED')`,
			claim.BlobID, claim.OwnerID, claim.Key, claim.Token, s.Epoch).
			Scan(&id); err != nil {
			return err
		}
		if claim.Epoch != s.Epoch {
			return fault.New("state_conflict")
		}
		var asset, manifest string
		var durable bool
		// A later canonical whole-asset/account deletion dominates retention.
		// A mere tombstone, pending intent or unrelated journal receipt does not.
		err := tx.QueryRow(ctx, `SELECT r.asset_id::text,r.manifest_id::text,
                coalesce(p.state='DURABLE' AND p.envelope_hash=p.journal_reference AND p.action='MEDIA_ORIGINAL_PURGE'
                AND p.owner_id=r.owner_id AND p.targets->>'original_blob_id'=r.original_blob_id::text
                AND p.targets->>'variant_id'=r.variant_id::text AND p.targets->>'economy_request_id'=r.id::text
                AND p.targets->>'manifest_id'=r.manifest_id::text AND p.targets->>'asset_id'=r.asset_id::text,false)
            FROM app.economy_requests r LEFT JOIN app.privacy_intents p ON p.id=r.privacy_intent_id
            WHERE r.original_blob_id=$1 AND r.owner_id=$2 AND r.state='APPLIED' AND r.recovery_epoch=$3
            AND NOT EXISTS(SELECT 1 FROM app.account_deletions d WHERE d.owner_id=r.owner_id AND d.recovery_epoch=$3 AND d.journal_reference IS NOT NULL)
            AND NOT EXISTS(SELECT 1 FROM app.attachment_actions c WHERE c.asset_id=r.asset_id AND c.owner_id=r.owner_id
                AND c.state IN ('ACCEPTED','COMPLETE') AND c.action->>'kind' IN ('DETACH','CANCEL_UPLOAD')
                AND (c.action->'fence'->>'asset_generation')::bigint>=r.generation)
            ORDER BY r.created_at DESC LIMIT 1`, claim.BlobID, claim.OwnerID, s.Epoch).Scan(&asset, &manifest, &durable)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		required = true
		if !durable {
			return fault.New("state_conflict")
		}
		copies, err = retainedCopies(ctx, tx, claim.OwnerID, asset, manifest, s.Epoch)
		return err
	})
	return copies, required, err
}
