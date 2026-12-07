package recovery

import (
	"encoding/json"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
	"memoryplanet/contracts/uploads"
)

// ImportFileInspection binds a historical source admission to the current
// attachment agreement. Names/captions are checked as source input, not reapplied.
type ImportFileInspection struct {
	Stamp            Stamp                      `json:"stamp"`
	Request          archives.ImportFileRequest `json:"request"`
	KnownPreparation *uploads.Preparation       `json:"known_preparation,omitempty"`
}

func (i ImportFileInspection) Valid() bool {
	w := i.Request.Workflow
	return i.Stamp.Valid() && w.Kind == "IMPORT" && w.Generation > 0 && w.OwnerGeneration > 0 &&
		discovery.ValidID(w.ID) && discovery.ValidID(w.OwnerID) && discovery.ValidID(w.RecoveryEpoch) &&
		discovery.ValidID(
			i.Request.ItemKey,
		) && discovery.ValidID(i.Request.FileKey) && i.Request.FileKey == i.Request.File.Key
}
func (i ImportFileInspection) Digest() string { raw, _ := json.Marshal(i); return privacy.HexHash(raw) }

type ImportFileCheckpoint struct {
	Stamp         Stamp  `json:"stamp"`
	WorkflowID    string `json:"workflow_id"`
	ItemKey       string `json:"item_key"`
	FileKey       string `json:"file_key"`
	RequestSHA256 string `json:"request_sha256"`
	// UNSEEN, RETAINED, REMOVED or INTERRUPTED. No outcome opens a transfer.
	Outcome    string                `json:"outcome"`
	Historical *uploads.Preparation  `json:"historical,omitempty"`
	Resolution *AttachmentResolution `json:"resolution,omitempty"`
}
