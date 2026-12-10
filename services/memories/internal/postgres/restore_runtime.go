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

// ReconcileRestoreRuntime closes historical delivery work only after the owners
// agree on the restored data. It never replays an old upload or attachment action.
func ReconcileRestoreRuntime(ctx context.Context, tx pgx.Tx) (wire.RuntimeResult, error) {
	out := wire.RuntimeResult{Owner: "memories"}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	var unreconciled bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.owner_commands)
        OR EXISTS(SELECT 1 FROM app.owner_command_receipts)
        OR EXISTS(SELECT 1 FROM app.relationship_commands)
        OR EXISTS(SELECT 1 FROM app.relationship_attempts)
        OR EXISTS(SELECT 1 FROM runtime.prepared_receipts)
        OR EXISTS(SELECT 1 FROM runtime.prepared_gates)
        OR EXISTS(SELECT 1 FROM pg_prepared_xacts WHERE database=current_database())`).Scan(&unreconciled); err != nil {
		return out, err
	}
	if unreconciled {
		return out, errors.New("distributed command authority must be reconciled before runtime recovery")
	}
	if err = verifyRuntimeDependencies(ctx, tx, stamp); err != nil {
		return out, err
	}
	var previous wire.Stamp
	err = tx.QueryRow(ctx, `SELECT stamp FROM app.restore_runtime WHERE restore_id=$1`, stamp.RestoreID).
		Scan(&previous)
	if err == nil {
		if previous != stamp {
			return out, errors.New("memories restore journal changed")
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
	var invalid bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.jobs
 WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')
 AND kind NOT IN ('PRIVACY_JOURNAL','UPLOAD_SAGA','ATTACHMENT_ACTION','ECONOMY_COMMAND','ASSET_REFRESH'))`).Scan(&invalid); err != nil {
		return out, err
	}
	if invalid {
		return out, errors.New("unsupported memories recovery work")
	}
	statements := []string{
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,heartbeat_at=NULL,
 sensitive_payload_encrypted=NULL,sensitive_payload_key_id=NULL,last_error_code='processing_interrupted',updated_at=now()
 WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')`,
		`UPDATE app.job_attempts SET finished_at=now(),outcome='CANCELLED',error_code='processing_interrupted' WHERE finished_at IS NULL`,
		`UPDATE app.idempotency_records i SET state='SUCCEEDED',expires_at=greatest(i.expires_at,now()+interval '24 hours')
 FROM app.upload_sagas s WHERE s.state='PENDING' AND i.actor_id=s.owner_id AND i.resource_id=s.id`,
		`UPDATE app.upload_sagas SET state='CANCELLED',error_code='state_conflict',completed_at=now() WHERE state='PENDING'`,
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
 AND NOT EXISTS(SELECT 1 FROM app.upload_sagas WHERE state='PENDING')`, stamp.Epoch).
		Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("memories runtime recovery incomplete")
	}
	return nil
}
