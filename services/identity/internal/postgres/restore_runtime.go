package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recovery"
)

// ReconcileRestoreRuntime resumes durable admissions, never restored browser
// authority. New job identities fence old leases; quota commands keep their
// original immutable IDs/hashes so Media can return its prior receipt.
func ReconcileRestoreRuntime(ctx context.Context, tx pgx.Tx) (wire.RuntimeResult, error) {
	out := wire.RuntimeResult{Owner: "identity"}
	stamp, err := recovery.CurrentStamp(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Stamp = stamp
	raw, err := json.Marshal(stamp)
	if err != nil {
		return out, err
	}
	var matches bool
	err = tx.QueryRow(ctx, `SELECT stamp=$2::jsonb FROM app.restore_runtime WHERE restore_id=$1`, stamp.RestoreID, raw).
		Scan(&matches)
	if err == nil {
		if !matches {
			return out, errors.New("identity restore journal changed")
		}
		if err = verifyRestoredIdentityRuntime(ctx, tx, stamp); err != nil {
			return out, err
		}
		out.Reconciled = true
		return out, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	var invalid bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.jobs WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')
 AND kind NOT IN ('MAIL','PRIVACY_JOURNAL','ADMIN_QUOTA','ADMIN_ACCOUNT'))
 OR EXISTS(SELECT 1 FROM app.admin_commands WHERE state='ACCEPTED' AND action NOT IN ('quota.default','quota.override','account.block','account.revoke_sessions'))
 OR EXISTS(SELECT 1 FROM app.privacy_intents WHERE state='PENDING')
 OR EXISTS(SELECT 1 FROM app.admin_target_receipts WHERE recovery_epoch<>$1)
 OR EXISTS(SELECT 1 FROM app.operator_role_workflows)
 OR EXISTS(SELECT 1 FROM app.operator_role_receipts)`, stamp.Epoch).
		Scan(&invalid); err != nil {
		return out, err
	}
	if invalid {
		return out, errors.New("unsupported or incomplete identity recovery work")
	}
	if err = ReconcileRestoreCredentials(ctx, tx); err != nil {
		return out, err
	}
	statements := []string{
		`UPDATE app.jobs SET state='CANCELLED',lease_token=NULL,lease_until=NULL,heartbeat_at=NULL,
 sensitive_payload_encrypted=NULL,sensitive_payload_key_id=NULL,last_error_code='processing_interrupted',updated_at=now()
 WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED')`,
		`UPDATE app.job_attempts SET finished_at=now(),outcome='CANCELLED',error_code='processing_interrupted' WHERE finished_at IS NULL`,
		`UPDATE app.account_provisioning p SET state='CANCELLED',lease_token=NULL,lease_until=NULL
 FROM app.users u WHERE u.id=p.owner_id AND p.state='PENDING' AND (u.state IN ('DELETING','DELETED') OR u.generation<>p.generation)`,
		`UPDATE app.account_provisioning SET memories_done=false,media_done=false,lease_token=NULL,lease_until=NULL,
 attempts=0,available_at=now() WHERE state='PENDING'`,
		`UPDATE app.account_deletions d SET recovery_epoch=(SELECT restore_epoch FROM runtime.recovery_barrier WHERE singleton),
 generation=u.generation,lease_token=NULL,lease_until=NULL,attempts=0,available_at=now()
 FROM app.users u WHERE u.id=d.owner_id AND d.state='PENDING' AND u.state IN ('DELETING','DELETED')`,
		`UPDATE app.account_deletion_participants p SET fenced=false,complete=false,acknowledged_at=NULL
 FROM app.account_deletions d WHERE d.id=p.workflow_id AND d.state='PENDING'`,
		`INSERT INTO app.account_deletion_participants(workflow_id,participant)
 SELECT id,unnest(ARRAY['memories','media','archives','discovery']) FROM app.account_deletions WHERE state='PENDING' ON CONFLICT DO NOTHING`,

		`INSERT INTO app.jobs(owner_id,kind,aggregate_type,aggregate_id,dedupe_key,max_attempts)
 SELECT actor_id,CASE WHEN action IN ('quota.default','quota.override') THEN 'ADMIN_QUOTA' ELSE 'ADMIN_ACCOUNT' END,
 'admin_command',id,'restore:'||current_setting('memoryplanet.restore_id')||
 CASE WHEN action IN ('quota.default','quota.override') THEN ':quota:' ELSE ':account:' END||id::text,2147483647
 FROM app.admin_commands WHERE state='ACCEPTED'`,
	}
	for _, statement := range statements {
		if _, err = tx.Exec(ctx, statement); err != nil {
			return out, err
		}
	}
	if err = verifyRestoredIdentityRuntime(ctx, tx, stamp); err != nil {
		return out, err
	}
	if _, err = tx.Exec(
		ctx,
		`INSERT INTO app.restore_runtime(restore_id,stamp) VALUES($1,$2)`,
		stamp.RestoreID,
		raw,
	); err != nil {
		return out, err
	}
	out.Reconciled = true
	return out, nil
}
