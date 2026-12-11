//go:build integration

package migrations

import (
	migration "memoryplanet/platform/migrations"
	"slices"
	"strings"
)

// Upgrade fixtures use the exact permission inventory for their earlier schema.
// The production Apply still verifies the complete current policy afterwards.
func policyBeforeRuntimeActivation() migration.RuntimePolicy {
	out := policyBeforeReplicaLineages()
	out.ReadWrite = omit(out.ReadWrite, "app.binding_receipts", "app.object_replication_jobs", "app.object_replication_progress")
	out.ReadOnly = omit(out.ReadOnly, "app.object_replication_target", "app.legacy_import_budget_epochs")
	out.Denied = omit(out.Denied, "app.media_runtime_genesis")
	out.Execute = slices.DeleteFunc(slices.Clone(out.Execute), func(v string) bool { return strings.HasPrefix(v, "app.require_media_runtime(") })
	out.DeniedFunctions = omit(out.DeniedFunctions, "app.guard_attachment_binding()", "app.guard_media_runtime_genesis()",
		"app.queue_object_replication()", "app.guard_replication_job()", "app.guard_replication_progress()")
	return out
}

func policyBeforeReplicaLineages() migration.RuntimePolicy {
	out := runtimePolicy
	out.Denied = omit(out.Denied, "app.object_replication_lineages", "app.restore_media_control", "runtime.legacy_stage_source")
	out.DeniedFunctions = slices.DeleteFunc(slices.Clone(out.DeniedFunctions), func(v string) bool {
		return v == "app.keep_replication_history()" || strings.HasPrefix(v, "app.media_control_rebind_allowed(")
	})
	return out
}

func omit(values []string, absent ...string) []string {
	return slices.DeleteFunc(slices.Clone(values), func(value string) bool { return slices.Contains(absent, value) })
}
