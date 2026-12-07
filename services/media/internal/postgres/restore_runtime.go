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

// ReconcileRestoreRuntime closes historical leases and uncommitted destructive
// work after physical verification and agreement with the logical owner.
func ReconcileRestoreRuntime(ctx context.Context, tx pgx.Tx) (wire.RuntimeResult, error) {
	out := wire.RuntimeResult{Owner: "media"}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	var previous wire.Stamp
	err = tx.QueryRow(ctx, `SELECT stamp FROM app.restore_runtime WHERE restore_id=$1`, stamp.RestoreID).
		Scan(&previous)
	if err == nil {
		if previous != stamp {
			return out, errors.New("media restore journal changed")
		}
		if err = verifyRestoredRuntime(ctx, tx, stamp); err != nil {
			return out, err
		}
		out.Reconciled = true
		return out, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err = verifyKnownRestoreJobs(ctx, tx); err != nil {
		return out, err
	}
	if err = verifyEconomyRequests(ctx, tx, stamp); err != nil {
		return out, err
	}
	if err = reconcileRestoreSourcePins(ctx, tx, stamp); err != nil {
		return out, err
	}
	statements := []string{
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,heartbeat_at=NULL,
 last_error_code='processing_interrupted',updated_at=now() WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')`,
		`UPDATE app.job_attempts SET finished_at=now(),outcome='CANCELLED',error_code='processing_interrupted' WHERE finished_at IS NULL`,
		// Admission was accepted in an old generation; a new destructive attempt
		// requires a fresh user command and retained-copy validation.
		`UPDATE app.economy_requests SET state='FAILED',error_code='asset_changed',updated_at=now() WHERE state IN ('PENDING','APPLYING')`,
	}
	for _, sql := range statements {
		if _, err = tx.Exec(ctx, sql); err != nil {
			return out, err
		}
	}
	if _, err = tx.Exec(
		ctx,
		`UPDATE app.runtime_control SET restore_required=true,recovery_epoch=$1,updated_at=now() WHERE singleton`,
		stamp.Epoch,
	); err != nil {
		return out, err
	}
	if err = verifyRestoredRuntime(ctx, tx, stamp); err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_runtime(restore_id,stamp) VALUES($1,$2)`,
		stamp.RestoreID,
		stamp,
	); err != nil {
		return out, err
	}
	out.Reconciled = true
	return out, nil
}

func verifyRuntimeDependencies(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var accounts wire.AccountProof
	if err := tx.QueryRow(ctx, `SELECT proof FROM app.restore_account_proof WHERE restore_id=$1`, stamp.RestoreID).
		Scan(&accounts); err != nil {
		return err
	}
	if _, err := restoreaccounts.Proof(ctx, tx, VerifyRestoreAccounts, &accounts); err != nil {
		return err
	}
	var graph wire.AttachmentGraph
	if err := tx.QueryRow(ctx, `SELECT proof FROM app.restore_attachment_graph WHERE restore_id=$1`, stamp.RestoreID).
		Scan(&graph); err != nil {
		return err
	}
	if _, err := VerifyRestoreAttachmentGraph(ctx, tx, &graph); err != nil {
		return err
	}
	var economy wire.EconomyProof
	if err := tx.QueryRow(ctx, `SELECT proof FROM app.restore_economy_proof WHERE restore_id=$1`, stamp.RestoreID).
		Scan(&economy); err != nil {
		return err
	}
	_, err := restoreeconomy.Proof(ctx, tx, VerifyRestoreEconomy, &economy)
	return err
}

func verifyRestoredRuntime(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var valid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.runtime_control WHERE singleton AND restore_required AND recovery_epoch=$1)
 AND NOT EXISTS(SELECT 1 FROM app.jobs WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED'))
 AND NOT EXISTS(SELECT 1 FROM app.job_attempts WHERE finished_at IS NULL)
 AND NOT EXISTS(SELECT 1 FROM app.economy_requests WHERE state IN ('PENDING','APPLYING'))
 AND NOT EXISTS(SELECT 1 FROM app.upload_sessions WHERE storage_id IS NOT NULL OR NOT reservation_settled OR state NOT IN ('STORED','ABORTED'))
 AND NOT EXISTS(SELECT 1 FROM app.upload_parts)
 AND NOT EXISTS(SELECT 1 FROM app.storage_writes WHERE state<>'SETTLED')
 AND NOT EXISTS(SELECT 1 FROM app.archive_writes WHERE state<>'SETTLED')
 AND NOT EXISTS(SELECT 1 FROM app.import_file_writes WHERE state<>'SETTLED')
 AND NOT EXISTS(SELECT 1 FROM app.attachment_actions WHERE state='ACCEPTED')
 AND NOT EXISTS(SELECT 1 FROM app.storage_accounts q WHERE q.committed_bytes IS DISTINCT FROM
 (SELECT coalesce(sum(accounted_bytes),0) FROM app.blob_objects b WHERE b.owner_id=q.owner_id)
 OR q.reserved_bytes IS DISTINCT FROM
 (SELECT coalesce(sum(remaining_bytes),0) FROM app.import_item_budgets b WHERE b.owner_id=q.owner_id AND NOT closed))`, stamp.Epoch).
		Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("media runtime recovery incomplete")
	}
	if err = verifyRestoreSourcePins(ctx, tx, stamp); err != nil {
		return err
	}
	return verifyEconomyRequests(ctx, tx, stamp)
}
