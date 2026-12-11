package storagestage

import (
	"strings"

	"memoryplanet/platform/shardstage"
)

func project(name, key, columns, owner, from string) shardstage.Projection {
	table := shardstage.Table{Schema: "app", Name: name, Key: strings.Fields(key), Columns: strings.Fields(columns)}
	if from == "" {
		from = table.Qualified() + " AS t"
	}
	return shardstage.Projection{Table: table, Source: "SELECT " + shardstage.Destination(owner) + ",to_jsonb(t) FROM " + from}
}

func owned(name, key, columns string) shardstage.Projection {
	return project(name, key, columns, "t.owner_id", "")
}

// A closed cut changes the serving epoch, not the UUID, storage key, object
// version or lifecycle generation. Keep other historical epochs intact.
func inEpoch(p shardstage.Projection, epoch string) shardstage.Projection {
	p.Source = "SELECT " + shardstage.Destination("t.owner_id") + `,
		CASE WHEN t.recovery_epoch=c.recovery_epoch
			THEN to_jsonb(t)||jsonb_build_object('recovery_epoch',$2::uuid) ELSE to_jsonb(t) END
		FROM ` + p.Table.Qualified() + ` t CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Parameters = []any{epoch}
	return p
}

func bindings(epoch string) shardstage.Projection {
	p := owned("binding_receipts", "asset_id", `
		asset_id memory_id owner_id generation logical_revision last_event_id recovery_epoch accepted_at updated_at`)
	p.OptionalSourceTable = true
	return inEpoch(p, epoch)
}

func projections(epoch string) []shardstage.Projection {
	return []shardstage.Projection{
		owned("storage_accounts", "owner_id", `
		owner_id generation identity_version tombstoned limit_bytes override_bytes committed_bytes reserved_bytes
		version updated_at policy_applied_version`),
		owned("account_provisioning", "workflow_id", "workflow_id owner_id generation recovery_epoch created_at"),
		inEpoch(owned("archive_workflows", "id", `
			id owner_id kind generation owner_generation recovery_epoch state requested_bytes reserved_bytes released created_at updated_at`), epoch),
		inEpoch(owned("blob_objects", "id", `
		id owner_id purpose object_key state expected_bytes actual_bytes sha256 mime recovery_epoch retirement_id
		delete_claim deleted_at created_at accounted_bytes write_job_id write_lease_token asset_id archive_workflow_id health`), epoch),
		inEpoch(owned("physical_assets", "id", `
		id owner_id memory_id upload_id owner_generation memory_generation generation recovery_epoch kind filename
		original_blob_id state revision manifest_id original_available source_quality failure_code metadata created_at updated_at
		processing_recipe economy_variant_id`), epoch),
		project("physical_variants", "id", `
		id asset_id generation manifest_id blob_id role mime bytes sha256 width height duration_ms metadata_sanitized`,
			"a.owner_id", "app.physical_variants t JOIN app.physical_assets a ON a.id=t.asset_id"),
		owned("upload_sessions", "id", `
		id owner_id asset_id blob_id preparation preparation_hash expected_bytes expected_sha256 reservation_bytes
		reservation_settled part_size part_count storage_id state generation expires_at created_at updated_at
		finalize_manifest_hash renew_count archive_workflow_id filename`),
		project("upload_parts", "upload_id part_number", "upload_id part_number expected_bytes expected_sha256 reported_etag",
			"u.owner_id", "app.upload_parts t JOIN app.upload_sessions u ON u.id=t.upload_id"),
		owned("pin_workflows", "id", "id caller owner_id recovery_epoch request_hash state created_at released_at"),
		project("blob_pins", "workflow_id blob_id", "workflow_id blob_id", "w.owner_id",
			"app.blob_pins t JOIN app.pin_workflows w ON w.id=t.workflow_id"),
		project("archive_source_pins", "workflow_id asset_id", "workflow_id pin_id asset_id memory_id blob_id source",
			"w.owner_id", "app.archive_source_pins t JOIN app.archive_workflows w ON w.id=t.workflow_id"),
		owned("import_item_budgets", "workflow_id item_key", "workflow_id item_key owner_id request_hash reserved_bytes remaining_bytes closed"),
		project("import_budget_files", "workflow_id item_key file_key", `
		workflow_id item_key file_key input reservation_bytes upload_id`, "b.owner_id",
			"app.import_budget_files t JOIN app.import_item_budgets b USING(workflow_id,item_key)"),
		bindings(epoch),
	}
}
