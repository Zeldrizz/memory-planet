package recovery

import (
	"encoding/json"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/privacy"
)

// ImportFileContinuation contains only technical identifiers and admission
// hashes. Historical preparations and user metadata are never rewritten.
type ImportFileContinuation struct {
	InputSHA256      string            `json:"input_sha256"`
	Stamp            Stamp             `json:"stamp"`
	Workflow         archives.Workflow `json:"workflow"`
	ItemKey          string            `json:"item_key"`
	FileKey          string            `json:"file_key"`
	InspectionSHA256 string            `json:"inspection_sha256"`
	CheckpointSHA256 string            `json:"checkpoint_sha256"`
	Outcome          string            `json:"outcome"`
	OriginalUploadID string            `json:"original_upload_id"`
	OriginalAssetID  string            `json:"original_asset_id"`
	UploadID         string            `json:"upload_id"`
	AssetID          string            `json:"asset_id"`
	AdmissionEpoch   string            `json:"admission_epoch"`
	RequestSHA256    string            `json:"request_sha256"`
}

func (c ImportFileContinuation) Destination() archives.Workflow {
	w := c.Workflow
	w.RecoveryEpoch = c.Stamp.Epoch
	return w
}
func (c ImportFileContinuation) Digest() string {
	raw, _ := json.Marshal(c)
	return privacy.HexHash(raw)
}
