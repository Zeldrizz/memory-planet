package librarystage

import (
	"strings"

	"memoryplanet/platform/shardstage"
)

func table(name, key, columns string) shardstage.Table {
	return shardstage.Table{Schema: "app", Name: name, Key: strings.Fields(key), Columns: strings.Fields(columns)}
}

func owned(name, owner, key, columns string) shardstage.Projection {
	t := table(name, key, columns)
	return shardstage.Projection{Table: t, Source: "SELECT " + shardstage.Destination("t."+owner) + ",to_jsonb(t) FROM " + t.Qualified() + " AS t"}
}

func subjects() shardstage.Projection {
	t := table("subjects", "id", "id handle display_name avatar state generation version provisioned updated_at profile_version tombstoned")
	return shardstage.Projection{Table: t, Source: `WITH references_to_copy (destination_owner,subject) AS (
		SELECT id,id FROM app.subjects
		UNION ALL SELECT user_low_id,user_high_id FROM app.friendships
		UNION ALL SELECT user_high_id,user_low_id FROM app.friendships
		UNION ALL SELECT blocker_id,blocked_id FROM app.user_blocks
		UNION ALL SELECT blocked_id,blocker_id FROM app.user_blocks
		UNION ALL SELECT owner_id,member_user_id FROM app.audience_group_members
		UNION ALL SELECT c.owner_id,m.user_id FROM app.collection_members m JOIN app.collections c ON c.id=m.collection_id
		UNION ALL SELECT owner_id,actor_id FROM app.upload_sagas WHERE actor_id IS NOT NULL
		UNION ALL SELECT owner_id,created_by FROM app.memories WHERE created_by IS NOT NULL
		UNION ALL SELECT owner_id,actor_id FROM app.audit_events WHERE actor_id IS NOT NULL
	), copies AS (
		SELECT DISTINCT ` + shardstage.Destination("destination_owner") + ` AS shard,subject FROM references_to_copy
	)
	SELECT copies.shard,to_jsonb(s) FROM copies JOIN app.subjects s ON s.id=copies.subject`}
}

func mirrored(name, first, second, key, columns string) shardstage.Projection {
	t := table(name, key, columns)
	// Preserve the same committed relationship on both participant primaries.
	// DISTINCT collapses the two destinations when both users share a primary.
	return shardstage.Projection{Table: t, Source: "SELECT d.shard,to_jsonb(t) FROM " + t.Qualified() + " AS t " +
		"CROSS JOIN LATERAL (SELECT " + shardstage.Destination("t."+first) + " AS shard UNION SELECT " +
		shardstage.Destination("t."+second) + ") AS d"}
}

func collectionMembers() shardstage.Projection {
	t := table("collection_members", "collection_id user_id", "collection_id user_id role")
	return shardstage.Projection{Table: t, Source: `SELECT ` + shardstage.Destination("c.owner_id") + `,to_jsonb(m)
		FROM app.collection_members m JOIN app.collections c ON c.id=m.collection_id`}
}

func resourceOwners() shardstage.Projection {
	t := table("resource_owners", "kind resource_id", "kind resource_id owner_id")
	return shardstage.Projection{Table: t, Source: `
		WITH resources(kind,resource_id,owner_id,removed) AS (
			SELECT 'memory',id,owner_id,state IN ('PURGING','PURGED') FROM app.memories
			UNION ALL SELECT 'collection',id,owner_id,false FROM app.collections
			UNION ALL SELECT 'asset',id,owner_id,terminal OR state IN ('CANCELLED','PURGING','PURGED') FROM app.attachment_slots
		)
		SELECT ` + shardstage.Destination("r.resource_id") + `,
			jsonb_build_object('kind',r.kind,'resource_id',r.resource_id,'owner_id',
				CASE WHEN r.removed OR s.tombstoned THEN NULL ELSE r.owner_id END)
		FROM resources r JOIN app.subjects s ON s.id=r.owner_id`}
}

func projections(epoch string) []shardstage.Projection {
	return []shardstage.Projection{
		resourceOwners(),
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
		uploadSagas(epoch),
		owned("projection_changes", "owner_id", "owner_id revision", "owner_id revision memory_id requires_snapshot"),
		owned("privacy_intents", "owner_id", "id",
			"id owner_id action targets payload_digest state journal_reference created_at acknowledged_at envelope envelope_hash"),
		commandReceipts(),
		workflowJobs(),
		workflowAttempts(),
		owned("audit_events", "owner_id", "id", `
		id owner_id actor_id action entity_type entity_id entity_version safe_details created_at correlation_id memory_id`),
	}
}
