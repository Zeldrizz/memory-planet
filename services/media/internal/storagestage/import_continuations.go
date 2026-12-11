package storagestage

import "memoryplanet/platform/shardstage"

func budgetEpochs(epoch string) shardstage.Projection {
	p := owned("legacy_import_budget_epochs", "workflow_id item_key", "workflow_id item_key admission_epoch destination_epoch")
	p.Source = `SELECT ` + shardstage.Destination("b.owner_id") + `,jsonb_build_object(
		'workflow_id',b.workflow_id,'item_key',b.item_key,'admission_epoch',w.recovery_epoch,'destination_epoch',$2::uuid
	)
	FROM app.import_item_budgets b JOIN app.archive_workflows w ON w.id=b.workflow_id
	CROSS JOIN app.runtime_control c WHERE c.singleton AND NOT b.closed AND w.state<>'CLOSED'
	AND w.recovery_epoch=c.recovery_epoch`
	p.Parameters = []any{epoch}
	return p
}

func importFileWrites() shardstage.Projection {
	p := owned("import_file_writes", "id", "id workflow_id upload_id blob_id owner_id generation recovery_epoch state not_before created_at")
	p.Source = `SELECT ` + shardstage.Destination("t.owner_id") + `,
		to_jsonb(t)||jsonb_build_object('state',CASE WHEN t.state='IN_FLIGHT' THEN 'UNCERTAIN' ELSE t.state END)
		FROM app.import_file_writes t`
	return p
}
