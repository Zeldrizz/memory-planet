package postgres

import (
	"bytes"
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
)

// PinBlobs is called only after the Archives/Operator workflow proof is checked
// outside the transaction. The owner lock serializes all claims and releases.
func (s *Store) PinBlobs(ctx context.Context, input storage.Pin) error {
	return s.pin(ctx, input, false)
}
func (s *Store) ReleasePin(ctx context.Context, input storage.Pin) error {
	return s.pin(ctx, input, true)
}
func (s *Store) pin(ctx context.Context, input storage.Pin, release bool) error {
	pin, hash, err := input.Canonical(s.Epoch)
	if err != nil {
		return err
	}
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var tombstoned bool
		if err := tx.QueryRow(ctx, `SELECT tombstoned FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, pin.OwnerID).
			Scan(&tombstoned); err != nil {
			return err
		}
		if tombstoned && !release {
			return fault.New("state_conflict")
		}
		var previous []byte
		var state string
		err := tx.QueryRow(ctx, `SELECT request_hash,state FROM app.pin_workflows WHERE id=$1 FOR UPDATE`, pin.ID).
			Scan(&previous, &state)
		if err == nil {
			if !bytes.Equal(hash, previous) {
				return fault.New("idempotency_conflict")
			}
			if state == "RELEASED" {
				if release {
					return nil
				}
				return fault.New("state_conflict")
			}
			if !release {
				return nil
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		} else {
			state = "ACTIVE"
			if release {
				state = "RELEASED"
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.pin_workflows(id,caller,owner_id,recovery_epoch,request_hash,state,released_at)
                VALUES($1,$2,$3,$4,$5,$6,CASE WHEN $6='RELEASED' THEN now() END)`,
				pin.ID,
				pin.Caller,
				pin.OwnerID,
				pin.RecoveryEpoch,
				hash,
				state,
			); err != nil {
				return err
			}
		}
		if release {
			if _, err = tx.Exec(ctx, `DELETE FROM app.blob_pins WHERE workflow_id=$1`, pin.ID); err != nil {
				return err
			}
			_, err = tx.Exec(
				ctx,
				`UPDATE app.pin_workflows SET state='RELEASED',released_at=coalesce(released_at,now()) WHERE id=$1`,
				pin.ID,
			)
			return err
		}
		// No successful partial acquisition: every requested immutable object
		// must still exist and be outside DELETE_CLAIMED, or the whole tx aborts.
		for _, id := range pin.BlobIDs {
			var state, epoch, owner string
			if err = tx.QueryRow(ctx, `SELECT state,recovery_epoch::text,owner_id::text FROM app.blob_objects
                WHERE id=$1 FOR UPDATE`, id).Scan(&state, &epoch, &owner); err != nil {
				return err
			}
			if owner != pin.OwnerID || epoch != s.Epoch || (state != "AVAILABLE" && state != "RETIRED") {
				return fault.New("state_conflict")
			}
			if _, err = tx.Exec(
				ctx,
				`INSERT INTO app.blob_pins(workflow_id,blob_id) VALUES($1,$2)`,
				pin.ID,
				id,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) ClaimBlobDelete(ctx context.Context, owner, id string) (storage.DeleteClaim, error) {
	var out storage.DeleteClaim
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		var lockedOwner string
		if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, owner).
			Scan(&lockedOwner); err != nil {
			return err
		}
		var state string
		var action *string
		var token *string
		if err := tx.QueryRow(ctx, `SELECT id::text,owner_id::text,object_key,coalesce(actual_bytes,0),recovery_epoch::text,
            state,retirement_id::text,delete_claim::text FROM app.blob_objects WHERE id=$1 AND owner_id=$2 FOR UPDATE`, id, owner).
			Scan(&out.BlobID, &out.OwnerID, &out.Key, &out.Bytes, &out.Epoch, &state, &action, &token); err != nil {
			return err
		}
		var writing bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.storage_writes WHERE blob_id=$1 AND state<>'SETTLED' AND not_before>clock_timestamp()) OR EXISTS(SELECT 1 FROM app.archive_writes WHERE blob_id=$1 AND state<>'SETTLED' AND not_before>clock_timestamp()) OR EXISTS(SELECT 1 FROM app.import_file_writes WHERE blob_id=$1 AND state<>'SETTLED' AND not_before>clock_timestamp())`, id).
			Scan(&writing); err != nil {
			return err
		}
		if writing {
			return fault.New("state_conflict")
		}
		if out.Epoch != s.Epoch {
			return fault.New("state_conflict")
		}
		if state == "DELETE_CLAIMED" || state == "DELETED" {
			out.Token = *token
			return nil
		}
		if state != "RETIRED" || action == nil {
			return fault.New("state_conflict")
		}
		var allowed, pinned bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.attachment_actions WHERE id=$1 AND owner_id=$2
            AND state IN ('ACCEPTED','COMPLETE') AND action->>'kind' IN ('DETACH','CANCEL_UPLOAD'))
            OR EXISTS(SELECT 1 FROM app.variant_retirements r JOIN app.blob_objects b ON b.asset_id=r.asset_id
                WHERE r.id=$1 AND r.owner_id=$2 AND b.id=$3 AND b.purpose='VARIANT' AND r.recovery_epoch=b.recovery_epoch
                AND NOT EXISTS(SELECT 1 FROM app.physical_variants v JOIN app.physical_assets a ON a.id=v.asset_id
                    WHERE v.blob_id=b.id AND v.manifest_id=a.manifest_id))
            OR EXISTS(SELECT 1 FROM app.account_deletions d JOIN app.storage_accounts q ON q.owner_id=d.owner_id
                WHERE d.workflow_id=$1 AND d.owner_id=$2 AND d.journal_reference IS NOT NULL
                AND d.recovery_epoch=$4 AND q.tombstoned AND q.generation=d.generation)
            OR EXISTS(SELECT 1 FROM app.economy_requests r JOIN app.privacy_intents p ON p.id=r.privacy_intent_id
                JOIN app.physical_assets a ON a.id=r.asset_id
                WHERE r.id=$1 AND r.owner_id=$2 AND r.original_blob_id=$3 AND r.recovery_epoch=$4 AND r.state='APPLIED'
                AND a.economy_variant_id=r.variant_id AND NOT a.original_available
                AND p.action='MEDIA_ORIGINAL_PURGE' AND p.state='DURABLE' AND p.envelope_hash=p.journal_reference
                AND p.targets->>'original_blob_id'=$3::text AND p.targets->>'variant_id'=r.variant_id::text
                AND p.targets->>'economy_request_id'=r.id::text)
            OR EXISTS(SELECT 1 FROM app.archive_workflows w JOIN app.blob_objects b ON b.archive_workflow_id=w.id
                WHERE w.id=$1 AND w.owner_id=$2 AND b.id=$3 AND w.state='CLOSED'
                    AND w.recovery_epoch=$4 AND b.purpose IN('IMPORT','EXPORT')),
            (EXISTS(SELECT 1 FROM app.blob_pins WHERE blob_id=$3) OR EXISTS(SELECT 1 FROM runtime.recovery_pin_objects WHERE blob_id=$3))`, *action, owner, id, s.Epoch).
			Scan(&allowed, &pinned); err != nil {
			return err
		}
		if !allowed || pinned {
			return fault.New("state_conflict")
		}
		out.Token = uuid.NewString()
		_, err := tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='DELETE_CLAIMED',delete_claim=$2 WHERE id=$1`,
			id,
			out.Token,
		)
		return err
	})
	return out, err
}
func (s *Store) ConfirmBlobDeleted(ctx context.Context, claim storage.DeleteClaim) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		if claim.Epoch != s.Epoch {
			return fault.New("state_conflict")
		}
		var owner string
		if err := tx.QueryRow(ctx, `SELECT owner_id::text FROM app.storage_accounts WHERE owner_id=$1 FOR UPDATE`, claim.OwnerID).
			Scan(&owner); err != nil {
			return err
		}
		var accounted int64
		if err := tx.QueryRow(ctx, `SELECT accounted_bytes FROM app.blob_objects WHERE id=$1 AND owner_id=$2
            AND object_key=$3 AND recovery_epoch=$4 AND delete_claim=$5 AND state IN ('DELETE_CLAIMED','DELETED') FOR UPDATE`,
			claim.BlobID, owner, claim.Key, s.Epoch, claim.Token).Scan(&accounted); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fault.New("state_conflict")
			}
			return err
		}
		if accounted > 0 {
			if _, err := tx.Exec(ctx, `UPDATE app.storage_accounts SET committed_bytes=committed_bytes-$2,
                version=version+1,updated_at=now() WHERE owner_id=$1`, owner, accounted); err != nil {
				return err
			}
		}
		// This receipt is issued only after S3 confirms absence outside SQL.
		tag, err := tx.Exec(
			ctx,
			`UPDATE app.blob_objects SET state='DELETED',accounted_bytes=0,deleted_at=coalesce(deleted_at,now())
            WHERE id=$1 AND owner_id=$2 AND object_key=$3 AND recovery_epoch=$4 AND delete_claim=$5
                AND state IN ('DELETE_CLAIMED','DELETED')`,
			claim.BlobID,
			owner,
			claim.Key,
			s.Epoch,
			claim.Token,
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
