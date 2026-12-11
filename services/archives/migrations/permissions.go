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
		"app.account_deletions",
		"app.audit_events",
		"app.export_items",
		"app.import_item_files",
		"app.import_items",
		"app.import_sources",
		"app.owners",
		"app.privacy_replays",
		"app.request_receipts",
		"app.runtime_control",
		"app.workflows",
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
		"app.restore_archive_dispositions",
		"app.restore_archive_exports",
		"app.restore_archive_imports",
		"app.restore_import_budgets",
		"app.restore_import_checkpoints",
		"app.restore_import_continuations",
		"app.restore_import_library",
		"app.restore_import_memories",
		"runtime.recovery_barrier",
		"runtime.restore_activation",
		"runtime.restore_broker",
		"runtime.restore_event_checkpoints",
		"runtime.schema_migrations",
	},
	Denied: []string{
		"runtime.shard_identity",
		"runtime.legacy_stage_source",
		"runtime.bucket_routes",
		"runtime.restore_history",
	},
	Sequences: []string{},
	Execute: []string{
		shards.OwnerBucketSignature,
		shards.RequireBucketSignature,
		shards.ShardSignature,
		shards.CurrentBucketsSignature,
	},
	DeniedFunctions: []string{
		"runtime.bind_event_owner()",
		"runtime.guard_inbox_identity()",
		"runtime.enforce_recovery_barrier()",
		"runtime.install_recovery_guards()",
	},
}

func VerifyRuntimePermissions(ctx context.Context, tx pgx.Tx) error {
	return runtimePolicy.Verify(ctx, tx, "archives")
}
