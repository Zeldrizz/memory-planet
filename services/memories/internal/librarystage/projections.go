package librarystage

import (
	"strings"

	"memoryplanet/platform/shardstage"
)

type projection struct {
	table  shardstage.Table
	source string
}

func table(name, key, columns string) shardstage.Table {
	return shardstage.Table{Schema: "app", Name: name, Key: strings.Fields(key), Columns: strings.Fields(columns)}
}

func destination(owner string) string {
	// Same formula as runtime.owner_bucket. The legacy database has no shard
	// functions, so bind the entire validated map to the read-only projection.
	digest := "sha256(uuid_send(" + owner + "))"
	return "($1::text[])[1+get_byte(" + digest + ",0)*16+get_byte(" + digest + ",1)/16]"
}

func owned(name, owner, key, columns string) projection {
	t := table(name, key, columns)
	return projection{table: t, source: "SELECT " + destination("t."+owner) + ",to_jsonb(t) FROM " + t.Qualified() + " AS t"}
}

func subjects() projection {
	t := table("subjects", "id", "id handle display_name avatar state generation version provisioned updated_at profile_version tombstoned")
	return projection{table: t, source: `WITH references_to_copy (destination_owner,subject) AS (
		SELECT id,id FROM app.subjects
		UNION ALL SELECT user_low_id,user_high_id FROM app.friendships
		UNION ALL SELECT user_high_id,user_low_id FROM app.friendships
		UNION ALL SELECT blocker_id,blocked_id FROM app.user_blocks
		UNION ALL SELECT blocked_id,blocker_id FROM app.user_blocks
		UNION ALL SELECT owner_id,member_user_id FROM app.audience_group_members
		UNION ALL SELECT c.owner_id,m.user_id FROM app.collection_members m JOIN app.collections c ON c.id=m.collection_id
		UNION ALL SELECT owner_id,created_by FROM app.memories WHERE created_by IS NOT NULL
		UNION ALL SELECT owner_id,actor_id FROM app.audit_events WHERE actor_id IS NOT NULL
	), copies AS (
		SELECT DISTINCT ` + destination("destination_owner") + ` AS shard,subject FROM references_to_copy
	)
	SELECT copies.shard,to_jsonb(s) FROM copies JOIN app.subjects s ON s.id=copies.subject`}
}

func mirrored(name, first, second, key, columns string) projection {
	t := table(name, key, columns)
	// Preserve the same committed relationship on both participant primaries.
	// DISTINCT collapses the two destinations when both users share a primary.
	return projection{table: t, source: "SELECT d.shard,to_jsonb(t) FROM " + t.Qualified() + " AS t " +
		"CROSS JOIN LATERAL (SELECT " + destination("t."+first) + " AS shard UNION SELECT " +
		destination("t."+second) + ") AS d"}
}

func collectionMembers() projection {
	t := table("collection_members", "collection_id user_id", "collection_id user_id role")
	return projection{table: t, source: `SELECT ` + destination("c.owner_id") + `,to_jsonb(m)
		FROM app.collection_members m JOIN app.collections c ON c.id=m.collection_id`}
}

var projections = []projection{
	subjects(),
	owned("owner_revisions", "owner_id", "owner_id", "owner_id spatial_revision"),
	owned("account_provisioning", "owner_id", "workflow_id", "workflow_id owner_id generation recovery_epoch completed_at"),
	mirrored("friendships", "user_low_id", "user_high_id", "id", `
		id user_low_id user_high_id requested_by state created_at accepted_at version`),
	mirrored("user_blocks", "blocker_id", "blocked_id", "blocker_id blocked_id", "blocker_id blocked_id created_at"),
	owned("audience_groups", "owner_id", "id", "id owner_id name normalized_name description version created_at updated_at"),
	owned("audience_group_members", "owner_id", "group_id member_user_id", "owner_id group_id member_user_id created_at"),
	owned("access_categories", "owner_id", "id", "id owner_id name normalized_name description is_private_system version created_at updated_at"),
	owned("category_group_grants", "owner_id", "category_id group_id", "owner_id category_id group_id created_at"),
	owned("tags", "owner_id", "id", "id owner_id name normalized_name version created_at updated_at"),
	owned("collections", "owner_id", "id", `
		id owner_id title description version created_at updated_at share_with_friends access_category_id collaborative`),
	collectionMembers(),
	owned("memories", "owner_id", "id", `
		id owner_id access_category_id state state_before_trash title body_markdown approved_location
		location_source location_accuracy_m place_label place_provider place_provider_reference capture_local capture_utc
		capture_timezone capture_timezone_status capture_offset_minutes capture_precision capture_source version
		lifecycle_generation created_at updated_at trashed_at purge_after purged_at created_by`),
	owned("memory_tags", "owner_id", "memory_id tag_id", "owner_id memory_id tag_id"),
	owned("collection_memories", "owner_id", "collection_id memory_id", "owner_id collection_id memory_id position"),
	owned("attachment_slots", "owner_id", "id", `
		id owner_id memory_id upload_session_id state kind display_name caption position generation memory_generation
		owner_generation version physical_revision descriptor failure_code created_at updated_at request_hash physical_hash terminal`),
	owned("audit_events", "owner_id", "id", `
		id owner_id actor_id action entity_type entity_id entity_version safe_details created_at correlation_id memory_id`),
}
