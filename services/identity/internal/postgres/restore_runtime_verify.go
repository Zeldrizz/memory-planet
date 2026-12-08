package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	wire "memoryplanet/contracts/recovery"
)

// Offline success is a statement about current state, never permission to skip
// verification after a prior receipt. No browser authority or stale lease may
// reappear while the restore target is still closed.
func verifyRestoredIdentityRuntime(ctx context.Context, tx pgx.Tx, stamp wire.Stamp) error {
	var valid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM app.runtime_control WHERE singleton AND restore_required AND recovery_epoch=$2)
 AND NOT EXISTS(SELECT 1 FROM app.sessions WHERE revoked_at IS NULL)
 AND NOT EXISTS(SELECT 1 FROM app.email_tokens WHERE invalidated_at IS NULL)
 AND NOT EXISTS(SELECT 1 FROM app.privacy_intents WHERE state='PENDING')
 AND NOT EXISTS(SELECT 1 FROM app.job_attempts WHERE finished_at IS NULL)
 AND NOT EXISTS(SELECT 1 FROM app.admin_target_receipts WHERE recovery_epoch<>$2)
 AND NOT EXISTS(SELECT 1 FROM app.operator_role_workflows)
 AND NOT EXISTS(SELECT 1 FROM app.operator_role_receipts)
 AND NOT EXISTS(SELECT 1 FROM app.jobs j WHERE state IN ('PENDING','RUNNING','RETRY_WAIT','FAILED') AND
 (state<>'PENDING' OR kind NOT IN ('ADMIN_QUOTA','ADMIN_ACCOUNT') OR aggregate_type<>'admin_command' OR attempt_count<>0
 OR lease_token IS NOT NULL OR lease_until IS NOT NULL OR heartbeat_at IS NOT NULL
 OR sensitive_payload_encrypted IS NOT NULL OR sensitive_payload_key_id IS NOT NULL OR NOT EXISTS(
 SELECT 1 FROM app.admin_commands c WHERE c.id=j.aggregate_id AND c.actor_id=j.owner_id AND c.state='ACCEPTED'
 AND j.kind=CASE WHEN c.action IN ('quota.default','quota.override') THEN 'ADMIN_QUOTA' ELSE 'ADMIN_ACCOUNT' END
 AND j.dedupe_key='restore:'||$1::uuid::text||CASE WHEN c.action IN ('quota.default','quota.override') THEN ':quota:' ELSE ':account:' END||c.id::text)))
 AND NOT EXISTS(SELECT 1 FROM app.admin_commands c WHERE c.state='ACCEPTED' AND
 (c.action NOT IN ('quota.default','quota.override','account.block','account.revoke_sessions')
 OR (SELECT count(*) FROM app.jobs j WHERE j.aggregate_id=c.id AND j.owner_id=c.actor_id AND j.state='PENDING'
 AND j.kind=CASE WHEN c.action IN ('quota.default','quota.override') THEN 'ADMIN_QUOTA' ELSE 'ADMIN_ACCOUNT' END
 AND j.dedupe_key='restore:'||$1::uuid::text||CASE WHEN c.action IN ('quota.default','quota.override') THEN ':quota:' ELSE ':account:' END||c.id::text)<>1))
 AND NOT EXISTS(SELECT 1 FROM app.account_provisioning p JOIN app.users u ON u.id=p.owner_id WHERE p.state='PENDING'
 AND (p.lease_token IS NOT NULL OR p.lease_until IS NOT NULL OR p.attempts<>0 OR u.state IN ('DELETING','DELETED') OR u.generation<>p.generation))
 AND NOT EXISTS(SELECT 1 FROM app.account_deletions d JOIN app.users u ON u.id=d.owner_id WHERE d.state='PENDING'
 AND (d.recovery_epoch<>$2 OR d.generation<>u.generation OR u.state NOT IN ('DELETING','DELETED')
 OR d.lease_token IS NOT NULL OR d.lease_until IS NOT NULL OR d.attempts<>0))`, stamp.RestoreID, stamp.Epoch).
		Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("identity recovery state changed after reconciliation")
	}
	return nil
}
