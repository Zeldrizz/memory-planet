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
		"geodata",
		"runtime",
	},
	ReadWrite: []string{
		"app.account_deletions",
		"app.candidate_points",
		"app.inventory_cursor",
		"app.owner_segments",
		"app.projection_gc",
		"app.privacy_replays",
		"app.runtime_control",
		"runtime.inbox",
		"runtime.outbox",
		"runtime.quarantine",
		"runtime.rejected_messages",
	},
	ReadOnly: []string{
		"app.restore_account_fences",
		"app.restore_account_proof",
		"app.restore_projection",
		"app.restore_projection_owners",
		"app.restore_projection_pages",
		"geodata.catalog_version",
		"geodata.cities",
		"geodata.city_names",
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
	Execute:   []string{shards.OwnerBucketSignature, shards.RequireBucketSignature, shards.ShardSignature, shards.CurrentBucketsSignature},
	DeniedFunctions: []string{
		"runtime.bind_event_owner()",
		"runtime.guard_inbox_identity()",
		"app.queue_retired_builds()",
		"runtime.enforce_recovery_barrier()",
		"runtime.install_recovery_guards()",
	},
}

func VerifyRuntimePermissions(ctx context.Context, tx pgx.Tx) error {
	return runtimePolicy.Verify(ctx, tx, "discovery")
}
