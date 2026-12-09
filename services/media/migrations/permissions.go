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
		"app.account_deletion_objects",
		"app.account_deletions",
		"app.account_provisioning",
		"app.archive_capacity",
		"app.archive_source_pins",
		"app.archive_workflows",
		"app.archive_writes",
		"app.attachment_actions",
		"app.audit_events",
		"app.blob_objects",
		"app.blob_pins",
		"app.economy_commands",
		"app.economy_requests",
		"app.import_budget_files",
		"app.import_file_writes",
		"app.import_item_budgets",
		"app.inventory_cursors",
		"app.job_attempts",
		"app.jobs",
		"app.physical_assets",
		"app.physical_variants",
		"app.pin_workflows",
		"app.privacy_intents",
		"app.privacy_replays",
		"app.quota_commands",
		"app.runtime_control",
		"app.storage_accounts",
		"app.storage_policy",
		"app.storage_writes",
		"app.upload_cancellations",
		"app.upload_commands",
		"app.upload_parts",
		"app.upload_sessions",
		"app.variant_retirements",
		"runtime.inbox",
		"runtime.outbox",
		"runtime.quarantine",
		"runtime.rejected_messages",
	},
	ReadOnly: []string{
		"app.import_file_continuations",
		"app.restore_account_fences",
		"app.restore_account_proof",
		"app.restore_archive_closures",
		"app.restore_archive_exports",
		"app.restore_archive_imports",
		"app.restore_attachment_graph",
		"app.restore_attachment_purge_graph",
		"app.restore_attachment_purges",
		"app.restore_attachments",
		"app.restore_economy_commands",
		"app.restore_economy_proof",
		"app.restore_import_budgets",
		"app.restore_import_continuations",
		"app.restore_import_files",
		"app.restore_object_attempts",
		"app.restore_object_deletions",
		"app.restore_objects",
		"app.restore_runtime",
		"app.restore_source_pin_sets",
		"app.restore_storage",
		"app.restore_transfer_sources",
		"runtime.recovery_barrier",
		"runtime.recovery_pin_objects",
		"runtime.recovery_pin_sets",
		"runtime.restore_activation",
		"runtime.restore_broker",
		"runtime.restore_event_checkpoints",
		"runtime.schema_migrations",
	},
	Denied: []string{
		"runtime.control_placement",
		"runtime.shard_identity",
		"runtime.bucket_routes",
		"runtime.restore_history",
	},
	Sequences: []string{},
	Execute: []string{
		shards.OwnerBucketSignature,
		shards.RequireBucketSignature,
		shards.ShardSignature,
		shards.CurrentBucketsSignature,
		shards.RequireBucketsSignature,
		shards.RequireControlSignature,
		"app.advance_usage_from_blob()",
		"app.advance_usage_from_quota()",
	},
	DeniedFunctions: []string{
		"app.guard_media_job_binding()",
		"app.guard_archive_write_binding()",
		"app.guard_economy_request_binding()",
		"app.guard_economy_command_binding()",
		"app.guard_quota_command()",
		"runtime.bind_event_owner()",
		"runtime.guard_inbox_identity()",
		"runtime.acquire_recovery_pins(wanted_id uuid, wanted_epoch bigint)",
		"runtime.enforce_recovery_barrier()",
		"runtime.install_recovery_guards()",
		"runtime.release_recovery_pins(wanted_id uuid, wanted_epoch bigint)",
	},
}

func VerifyRuntimePermissions(ctx context.Context, tx pgx.Tx) error {
	return runtimePolicy.Verify(ctx, tx, "media")
}
