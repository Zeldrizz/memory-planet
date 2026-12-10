package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/restoreaccounts"
	"memoryplanet/platform/restoreeconomy"
)

// VerifyRecoveryActivation validates current owner state before every pre-open vote.
func VerifyRecoveryActivation(ctx context.Context, tx pgx.Tx, p wire.ActivationPlan) error {
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return err
	}
	if stamp != p.Stamp {
		return errors.New("activation stamp differs")
	}
	if err := verifyRuntimeDependencies(ctx, tx, p.Stamp); err != nil {
		return err
	}
	if err := verifyRestoredRuntime(ctx, tx, p.Stamp); err != nil {
		return err
	}
	if _, err := restoreaccounts.Proof(ctx, tx, VerifyRestoreAccounts, &p.Accounts); err != nil {
		return err
	}
	if _, err := restoreeconomy.Proof(ctx, tx, VerifyRestoreEconomy, &p.Economy); err != nil {
		return err
	}
	if _, err := VerifyRestoredPurgeGraph(ctx, tx, &p.Attachments); err != nil {
		return err
	}
	if _, err := VerifyRestoredArchiveGraph(ctx, tx, &p.Archives); err != nil {
		return err
	}
	var manifestDigest string
	if p.Layout != nil {
		manifestDigest = p.Layout.ManifestSHA256
	}
	var complete bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_storage WHERE singleton AND restore_id=$1 AND source_bucket=$2 AND target_bucket=$3 AND journal_digest=$4 AND coalesce(replica_id::text,'')=$5
 AND (replica_id IS NULL OR replica_manifest_sha256 IS NOT NULL)
 AND ($6='' OR replica_manifest_sha256=$6) AND verified_at IS NOT NULL AND transfers_reconciled_at IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM app.restore_objects WHERE restore_id=$1 AND verified_at IS NULL)
 AND NOT EXISTS(SELECT 1 FROM app.restore_object_attempts WHERE restore_id=$1 AND abandoned_at IS NOT NULL AND cleaned_at IS NULL)`, p.Stamp.RestoreID, p.Storage.SourceBucket, p.Storage.TargetBucket, p.Stamp.JournalDigest, p.Storage.ReplicaID, manifestDigest).
		Scan(&complete); err != nil {
		return err
	}
	// Abandoned writes require separate physical quiescence and absence evidence;
	// their admission cannot be silently forgotten to obtain an activation vote.
	if !complete {
		return errors.New("physical restore or abandoned write cleanup incomplete")
	}
	var abandoned bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.restore_object_attempts WHERE restore_id=$1 AND abandoned_at IS NOT NULL)`, p.Stamp.RestoreID).
		Scan(&abandoned); err != nil {
		return err
	}
	if abandoned {
		if err := CompleteRestoreAbandoned(ctx, tx, p.Storage); err != nil {
			return err
		}
	}
	if err = CompleteRestoreGarbage(ctx, tx, p.Storage); err != nil {
		return err
	}
	if p.Layout != nil {
		if err = RebindRestoreReplication(ctx, tx, p); err != nil {
			return err
		}
		return RebindRestoreControl(ctx, tx, p)
	}
	return nil
}
