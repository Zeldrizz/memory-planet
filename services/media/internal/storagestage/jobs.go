package storagestage

import "memoryplanet/platform/shardstage"

// Jobs and external write receipts retain their original identities. An old
// lease remains useful as evidence of a write but cannot authorize a worker
// on the new primary.
const mediaWork = `
WITH work AS (
	SELECT j.id, u.owner_id, max(w.not_before) FILTER(WHERE w.state<>'SETTLED') AS not_before
	FROM app.jobs j JOIN app.upload_sessions u ON u.id=j.aggregate_id
	LEFT JOIN app.storage_writes w ON w.blob_id=u.blob_id
	WHERE ` + transferWork + `
	GROUP BY j.id,u.owner_id
	UNION ALL
	SELECT j.id, a.owner_id, max(w.not_before) FILTER(WHERE w.state<>'SETTLED')
	FROM app.jobs j JOIN app.physical_assets a ON a.id=j.aggregate_id
	LEFT JOIN app.storage_writes w ON w.job_id=j.id
	WHERE j.aggregate_type='asset' AND j.kind IN (` + codecKinds + `,'ASSET_RESULT')
	GROUP BY j.id,a.owner_id
	UNION ALL
	SELECT j.id,r.owner_id,NULL::timestamptz
	FROM app.jobs j JOIN app.attachment_actions r ON r.id=j.aggregate_id
	WHERE j.aggregate_type='attachment_action' AND j.kind='ACTION_RECEIPT' AND r.action->>'kind'='REPROCESS'
)`

const codecKinds = `'MEDIA_IMAGE','MEDIA_VIDEO','MEDIA_AUDIO','MEDIA_ATTACHMENT','MEDIA_PROCESS'`

func mediaJobs() shardstage.Projection {
	p := project("jobs", "id", `
		id owner_id kind aggregate_type aggregate_id aggregate_generation dedupe_key
		payload_version payload sensitive_payload_encrypted sensitive_payload_key_id
		state attempt_count max_attempts available_at lease_token lease_until heartbeat_at
		last_error_code created_at updated_at correlation_id repair_completed_at`, "m.owner_id", "")
	p.Source = mediaWork + `SELECT ` + shardstage.Destination("m.owner_id") + `, to_jsonb(j) || jsonb_build_object(
		'owner_id',m.owner_id,'lease_token',NULL,'lease_until',NULL,'heartbeat_at',NULL,
		'state',CASE WHEN j.state='RUNNING' THEN 'RETRY_WAIT' ELSE j.state END,
		'available_at',greatest(j.available_at,m.not_before)
	)
	FROM app.jobs j JOIN work m ON m.id=j.id`
	return p
}

func mediaAttempts() shardstage.Projection {
	p := project("job_attempts", "id",
		"id job_id attempt_no lease_token worker_role started_at finished_at outcome error_code", "m.owner_id", "")
	p.Source = mediaWork + `SELECT ` + shardstage.Destination("m.owner_id") + `,
		to_jsonb(a) || CASE WHEN a.finished_at IS NULL THEN jsonb_build_object(
			'finished_at',greatest(j.updated_at,a.started_at),'outcome','RETRY_WAIT','error_code','migration_interrupted')
		ELSE '{}'::jsonb END
		FROM app.job_attempts a JOIN app.jobs j ON j.id=a.job_id JOIN work m ON m.id=j.id`
	return p
}

func mediaWrites() shardstage.Projection {
	p := project("storage_writes", "id",
		"id owner_id blob_id job_id lease_token recovery_epoch state not_before created_at finished_at", "m.owner_id", "")
	p.Source = mediaWork + `SELECT ` + shardstage.Destination("m.owner_id") + `,
		to_jsonb(w) || CASE WHEN w.state='IN_FLIGHT' THEN jsonb_build_object(
			'state','UNCERTAIN','finished_at',greatest(w.created_at,j.updated_at))
		ELSE '{}'::jsonb END
		FROM app.storage_writes w JOIN app.jobs j ON j.id=w.job_id JOIN work m ON m.id=j.id`
	return p
}
