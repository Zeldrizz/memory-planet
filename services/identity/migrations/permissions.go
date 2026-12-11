package migrations

import (
	"context"

	"github.com/jackc/pgx/v5"

	migration "memoryplanet/platform/migrations"
	"memoryplanet/platform/shards"
)

// Runtime permissions are a service-owned, exhaustive schema contract. Add new
// objects deliberately; recovery metadata is not writable by the application.
var runtimePolicy = migration.RuntimePolicy{
	Schemas: []string{
		"app",
		"runtime",
	},
	ReadWrite: []string{
		"app.account_admin_audit",
		"app.account_administrators",
		"app.account_deletion_participants",
		"app.account_deletions",
		"app.account_provisioning",
		"app.account_registration_receipts",
		"app.login_directory",
		"app.login_releases",
		"app.registration_workflows",
		"app.registration_participants",
		"app.admin_commands",
		"app.admin_target_receipts",
		"app.audit_events",
		"app.email_tokens",
		"app.idempotency_records",
		"app.job_attempts",
		"app.jobs",
		"app.operator_commands",
		"app.operator_role_workflows",
		"app.operator_role_receipts",
		"app.privacy_intents",
		"app.privacy_replays",
		"app.rate_limits",
		"app.runtime_control",
		"app.sessions",
		"app.user_credentials",
		"app.users",
		"runtime.inbox",
		"runtime.outbox",
		"runtime.quarantine",
		"runtime.rejected_messages",
	},
	ReadOnly: []string{
		"app.legacy_token_locators",
		"app.restore_runtime",
		"runtime.recovery_barrier",
		"runtime.restore_activation",
		"runtime.restore_broker",
		"runtime.restore_event_checkpoints",
		"runtime.schema_migrations",
	},
	Denied: []string{
		"runtime.restore_history",
		"runtime.shard_identity",
		"runtime.legacy_stage_source",
		"runtime.bucket_routes",
		"runtime.identity_bootstrap",
	},
	Sequences: []string{
		"app.account_admin_audit_id_seq",
	},
	Execute: []string{shards.OwnerBucketSignature, shards.RequireBucketSignature, shards.ShardSignature, shards.CurrentBucketsSignature, shards.RequireBucketsSignature, "runtime.principal_bucket(principal_kind text, principal_login text)"},
	DeniedFunctions: []string{
		"app.guard_admin_command_binding()",
		"app.guard_admin_audit_entry()",
		"app.guard_operator_role_workflow()",
		"runtime.guard_identity_bootstrap()",
		"runtime.require_identity_bootstrap()",
		"runtime.require_unbootstrapped_bucket(requested_bucket integer, requested_service text, requested_shard text, requested_generation bigint, requested_epoch uuid)",
		"runtime.require_unbootstrapped_shard(requested_service text, requested_shard text, requested_epoch uuid)",
		"app.guard_operator_role_receipt()",
		"app.guard_admin_target_receipt()",
		"runtime.bind_event_owner()",
		"runtime.guard_inbox_identity()",
		"runtime.enforce_recovery_barrier()",
		"app.registration_workflow_guard()",
		"app.registration_participant_guard()",
		"app.login_release_guard()",
		"app.login_release_user_guard()",
		"runtime.install_recovery_guards()",
	},
}

func VerifyRuntimePermissions(ctx context.Context, tx pgx.Tx) error {
	return runtimePolicy.Verify(ctx, tx, "identity")
}
