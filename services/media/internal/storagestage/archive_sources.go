package storagestage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/shardstage"
)

func rebindMediaUpload(raw json.RawMessage, epoch string) (json.RawMessage, error) {
	var row struct {
		Record  map[string]json.RawMessage `json:"record"`
		Archive *archives.Workflow         `json:"archive_source"`
	}
	if err := json.Unmarshal(raw, &row); err != nil || row.Record == nil {
		return nil, errors.New("invalid staged Media upload")
	}
	if row.Archive == nil {
		return shardstage.RewriteUploadPreparation(raw, epoch, rewriteMediaHash)
	}
	var saved struct {
		ID          string                       `json:"id"`
		Bytes       int64                        `json:"expected_bytes"`
		SHA256      string                       `json:"expected_sha256"`
		Filename    string                       `json:"filename"`
		Fingerprint string                       `json:"preparation_hash"`
		Reservation int64                        `json:"reservation_bytes"`
		Request     archives.ImportSourceRequest `json:"preparation"`
	}
	data, err := json.Marshal(row.Record)
	if err != nil || json.Unmarshal(data, &saved) != nil {
		return nil, errors.New("invalid stored import source preparation")
	}
	q := saved.Request
	in := uploads.Input{Filename: q.Filename, Bytes: q.Bytes, MIME: q.MIME, SHA256: q.SHA256}
	if q.Workflow != *row.Archive || q.Kind != "IMPORT" || q.UploadID != saved.ID ||
		q.Bytes != saved.Bytes || q.Filename != saved.Filename || (q.SHA256 != "" && q.SHA256 != saved.SHA256) ||
		(saved.SHA256 != "" && !upload.ValidHash(saved.SHA256)) || saved.Reservation != 0 ||
		archiveio.Validate(q.Workflow, q.RecoveryEpoch) != nil || upload.Validate(&in, archiveio.MaxBytes) != nil ||
		in.Filename != q.Filename || in.MIME != q.MIME {
		return nil, errors.New("archive source request differs from the admitted upload")
	}
	source, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(source)
	if saved.Fingerprint != "\\x"+hex.EncodeToString(digest[:]) {
		return nil, errors.New("archive source admission fingerprint differs")
	}
	q.RecoveryEpoch = epoch
	row.Record["preparation"], err = json.Marshal(q)
	if err != nil {
		return nil, err
	}
	digest = sha256.Sum256(row.Record["preparation"])
	row.Record["preparation_hash"], err = json.Marshal("\\x" + hex.EncodeToString(digest[:]))
	if err != nil {
		return nil, err
	}
	return json.Marshal(row.Record)
}

func archiveWrites(epoch string) shardstage.Projection {
	p := owned("archive_writes", "id", "id workflow_id blob_id owner_id recovery_epoch generation state not_before created_at")
	p.Source = `SELECT ` + shardstage.Destination("t.owner_id") + `,to_jsonb(t)||jsonb_build_object(
		'recovery_epoch',CASE WHEN t.recovery_epoch=c.recovery_epoch THEN $2::uuid ELSE t.recovery_epoch END,
		'state',CASE WHEN t.state='IN_FLIGHT' THEN 'UNCERTAIN' ELSE t.state END
	) FROM app.archive_writes t CROSS JOIN app.runtime_control c WHERE c.singleton`
	p.Parameters = []any{epoch}
	return p
}
