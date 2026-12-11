package storagestage

import (
	"encoding/hex"
	"encoding/json"
	"errors"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/shardstage"
)

func mediaUploadSessions(epoch string) shardstage.Projection {
	p := owned("upload_sessions", "id", `
		id owner_id asset_id blob_id preparation preparation_hash expected_bytes expected_sha256 reservation_bytes
		reservation_settled part_size part_count storage_id state generation expires_at created_at updated_at
		finalize_manifest_hash renew_count archive_workflow_id filename`)
	p.Source = `SELECT ` + shardstage.Destination("u.owner_id") + `, jsonb_build_object(
		'id',u.id,'owner',u.owner_id,'asset',u.asset_id,'memory',a.memory_id,'source_epoch',c.recovery_epoch,
		'active',u.archive_workflow_id IS NULL AND NOT (u.preparation ? 'import') AND u.state IN ('INITIALIZING','UPLOADING','FINALIZING','STORED')
			AND a.state NOT IN ('CANCELLED','PURGING','PURGED') AND NOT q.tombstoned,
		'archive_source',CASE WHEN w.kind='IMPORT' AND w.state<>'CLOSED' AND NOT q.tombstoned
			AND u.state IN ('INITIALIZING','UPLOADING','FINALIZING','STORED') THEN jsonb_build_object(
			'id',w.id,'owner_id',w.owner_id,'kind',w.kind,'generation',w.generation,
			'owner_generation',w.owner_generation,'recovery_epoch',w.recovery_epoch
		) ELSE NULL END,
		'record',to_jsonb(u)
	)
	FROM app.upload_sessions u LEFT JOIN app.physical_assets a ON a.id=u.asset_id
	JOIN app.storage_accounts q ON q.owner_id=u.owner_id
	LEFT JOIN app.archive_workflows w ON w.id=u.archive_workflow_id CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Transform = func(raw json.RawMessage) (json.RawMessage, error) {
		return rebindMediaUpload(raw, epoch)
	}
	return p
}

func rewriteMediaHash(row shardstage.UploadRow, preparation wire.Preparation) error {
	var stored string
	var bytes int64
	var digest string
	if json.Unmarshal(row.Record["preparation_hash"], &stored) != nil ||
		json.Unmarshal(row.Record["expected_bytes"], &bytes) != nil ||
		json.Unmarshal(row.Record["expected_sha256"], &digest) != nil {
		return errors.New("Media upload has invalid stored input")
	}
	previous := upload.Digest(row.Preparation)
	if stored != "\\x"+hex.EncodeToString(previous[:]) || preparation.Input.Bytes != bytes ||
		(preparation.Input.SHA256 != "" && preparation.Input.SHA256 != digest) || (digest != "" && !upload.ValidHash(digest)) {
		return errors.New("Media upload fingerprint does not match the stored preparation")
	}
	if err := upload.ValidatePreparation(preparation, preparation.Fence.RecoveryEpoch, wire.MaxBytes); err != nil {
		return errors.New("Media upload preparation is invalid")
	}
	hash := upload.Digest(preparation)
	encoded, err := json.Marshal("\\x" + hex.EncodeToString(hash[:]))
	if err != nil {
		return err
	}
	row.Record["preparation_hash"] = encoded
	return nil
}
