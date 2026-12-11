package placementcheck

import (
	"context"
	"fmt"
	"math"
)

// History follows the owner of the recorded operation. The immutable actor
// and target IDs stay in the payload even when the accounts live apart.
func legacyTables() []importTable {
	history := []importTable{
		table("idempotency_records", "actor_id", "actor_id route_scope key_hash", `
			actor_id route_scope key_hash request_hash state resource_id result_status safe_result created_at expires_at`),
		table("audit_events", "owner_id", "id", `
			id owner_id actor_id action entity_type entity_id entity_version safe_details created_at correlation_id`),
		table("privacy_intents", "owner_id", "id", `
			id owner_id action targets payload_digest state journal_reference created_at acknowledged_at envelope envelope_hash`),
		table("account_deletions", "owner_id", "id", `
			id owner_id generation recovery_epoch state available_at attempts lease_token lease_until created_at completed_at`),
		deletionParticipants(),
		table("admin_commands", "actor_id", "id", `
			id actor_id session_id route_scope key_hash request_hash binding_hash action target_id expected_version parameters
			state result receipt_hash created_at completed_at`),
		adminAudit(),
		jobHistory(),
		jobAttempts(),
		table("operator_commands", "command_id", "principal command_id", "principal command_id request result created_at"),
		rateHistory(),
	}
	return append(append([]importTable(nil), accountTables...), history...)
}

func deletionParticipants() importTable {
	t := table("account_deletion_participants", "", "workflow_id participant", `
		workflow_id participant fenced complete acknowledged_at`)
	t.projection = `SELECT workflow.owner_id::text,to_jsonb(p)
		FROM app.account_deletion_participants AS p
		JOIN app.account_deletions AS workflow ON workflow.id=p.workflow_id`
	t.targetProjection = t.projection
	return t
}

func adminAudit() importTable {
	t := table("account_admin_audit", "actor_id", "entry_id", `
		entry_id id actor_id target_id action reason previous_limit_bytes limit_bytes created_at`)
	t.identity = true
	// Upgrade the historical integer ID to the stable public cursor ID. Include
	// the frozen database ID so distinct source histories cannot share a key.
	t.projection = `SELECT a.actor_id::text,
		to_jsonb(a) || jsonb_build_object('entry_id',left(encode(sha256(convert_to(
			'memoryplanet/legacy-admin-audit/v1/' || b.database_id::text || '/' || a.id::text,'UTF8'
		)),'hex'),32)::uuid)
		FROM app.account_admin_audit AS a CROSS JOIN runtime.recovery_barrier AS b
		WHERE b.singleton`
	return t
}

// Before jobs acquired explicit owner IDs, a quota job used its command ID.
// Both the job and its attempt history must use the same authoritative actor.
const quotaJobOwner = `coalesce(j.owner_id,c.actor_id)`
const quotaJobJoin = `FROM app.jobs AS j LEFT JOIN app.admin_commands AS c
	ON j.kind='ADMIN_QUOTA' AND j.aggregate_type='admin_command' AND c.id=j.aggregate_id`

func jobHistory() importTable {
	t := table("jobs", "owner_id", "id", `
		id owner_id kind aggregate_type aggregate_id aggregate_generation dedupe_key payload_version payload
		sensitive_payload_encrypted sensitive_payload_key_id state attempt_count max_attempts available_at lease_token
		lease_until heartbeat_at last_error_code created_at updated_at correlation_id`)
	t.projection = "SELECT " + quotaJobOwner + "::text,to_jsonb(j) || jsonb_build_object('owner_id'," + quotaJobOwner + ") " + quotaJobJoin
	return t
}

func jobAttempts() importTable {
	t := table("job_attempts", "", "id", `
		id job_id attempt_no lease_token worker_role started_at finished_at outcome error_code`)
	t.projection = "SELECT " + quotaJobOwner + "::text,to_jsonb(attempt) " + quotaJobJoin +
		" JOIN app.job_attempts AS attempt ON attempt.job_id=j.id"
	t.targetProjection = `SELECT j.owner_id::text,to_jsonb(attempt)
		FROM app.job_attempts AS attempt JOIN app.jobs AS j ON j.id=attempt.job_id`
	return t
}

func rateHistory() importTable {
	t := table("rate_limits", "", "key_hash window_start", "key_hash window_start hits")
	t.bucket = true
	t.projection = `SELECT encode(key_hash,'hex'),to_jsonb(r) FROM app.rate_limits AS r`
	t.targetProjection = t.projection
	return t
}

func restartAuditSequences(ctx context.Context, primaries map[string]stagingPrimary) error {
	for id, primary := range primaries {
		var maxID int64
		if err := primary.tx.QueryRow(ctx, "SELECT coalesce(max(id),0) FROM app.account_admin_audit").Scan(&maxID); err != nil ||
			maxID < 0 || maxID == math.MaxInt64 {
			return fmt.Errorf("target %s has an invalid audit sequence bound", id)
		}
		// ALTER SEQUENCE is transactional. setval could outlive a rollback.
		if _, err := primary.tx.Exec(ctx, fmt.Sprintf("ALTER SEQUENCE app.account_admin_audit_id_seq RESTART WITH %d", maxID+1)); err != nil {
			return fmt.Errorf("target %s could not prepare its audit sequence", id)
		}
	}
	return nil
}
