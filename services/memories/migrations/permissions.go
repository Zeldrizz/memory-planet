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
		"app.access_categories",
		"app.account_deletions",
		"app.account_provisioning",
		"app.attachment_actions",
		"app.attachment_slots",
		"app.audience_group_members",
		"app.audience_groups",
		"app.audit_events",
		"app.category_group_grants",
		"app.collection_memories",
		"app.collection_members",
		"app.collections",
		"app.economy_approvals",
		"app.economy_commands",
		"app.export_snapshot_items",
		"app.export_snapshots",
		"app.friendships",
		"app.idempotency_records",
		"app.import_library_receipts",
		"app.import_memory_receipts",
		"app.import_workflows",
		"app.job_attempts",
		"app.jobs",
		"app.memories",
		"app.memory_tags",
		"app.owner_revisions",
		"app.owner_commands",
		"app.owner_command_receipts",
		"app.privacy_intents",
		"app.privacy_replays",
		"app.projection_changes",
		"app.rate_limits",
		"app.relationship_commands",
		"app.relationship_attempts",
		"app.runtime_control",
		"app.subjects",
		"app.tags",
		"app.upload_sagas",
		"app.user_blocks",
		"runtime.prepared_receipts",
		"runtime.prepared_gates",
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
		"app.restore_import_continuations",
		"app.restore_import_files",
		"app.restore_import_library",
		"app.restore_import_memories",
		"app.restore_runtime",
		"runtime.recovery_barrier",
		"runtime.restore_activation",
		"runtime.restore_broker",
		"runtime.restore_event_checkpoints",
		"runtime.schema_migrations",
	},
	Denied: []string{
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
		shards.PreparedIdentitySignature,
		"app.can_view_memory(viewer uuid, m app.memories)",
		"app.active_friends(one uuid, other uuid)",
		"app.can_contribute_collection(viewer uuid, c app.collections)",
		"app.can_edit_memory(viewer uuid, m app.memories)",
		"app.can_view_collection(viewer uuid, c app.collections, p_state text)",
		"app.can_view_policy(p_viewer uuid, p_owner uuid, p_state text, p_category uuid, p_groups uuid[])",
		"app.check_published_content()",
		"app.guard_private_category()",
		"app.live_subject(subject uuid)",
	},
	DeniedFunctions: []string{
		"runtime.guard_prepared_receipt()",
		"runtime.guard_prepared_gate()",
		"app.guard_relationship_command()",
		"app.guard_relationship_attempt()",
		"app.guard_owner_command()",
		"app.guard_owner_command_receipt()",
		"runtime.bind_event_owner()",
		"runtime.guard_inbox_identity()",
		"runtime.enforce_recovery_barrier()",
		"runtime.install_recovery_guards()",
	},
}

func VerifyRuntimePermissions(ctx context.Context, tx pgx.Tx) error {
	return runtimePolicy.Verify(ctx, tx, "memories")
}
