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
	out.ReadWrite = slices.DeleteFunc(slices.Clone(out.ReadWrite), func(v string) bool { return v == "app.binding_receipts" })
	out.DeniedFunctions = slices.DeleteFunc(slices.Clone(out.DeniedFunctions), func(v string) bool { return v == "app.guard_attachment_binding()" })
	out.Denied = slices.DeleteFunc(slices.Clone(out.Denied), func(v string) bool { return v == "app.media_runtime_genesis" })
	out.Execute = slices.DeleteFunc(slices.Clone(out.Execute), func(v string) bool { return strings.HasPrefix(v, "app.require_media_runtime(") })
	out.DeniedFunctions = slices.DeleteFunc(slices.Clone(out.DeniedFunctions), func(v string) bool { return v == "app.guard_media_runtime_genesis()" })
	return out
}

func policyBeforeReplicaLineages() migration.RuntimePolicy {
	out := runtimePolicy
	out.Denied = slices.DeleteFunc(slices.Clone(out.Denied), func(v string) bool { return v == "app.object_replication_lineages" || v == "app.restore_media_control" })
	out.DeniedFunctions = slices.DeleteFunc(slices.Clone(out.DeniedFunctions), func(v string) bool {
		return v == "app.keep_replication_history()" || strings.HasPrefix(v, "app.media_control_rebind_allowed(")
	})
	return out
}
