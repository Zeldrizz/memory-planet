package recovery

import (
	"strings"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
)

// ArchiveImport describes a verified source that has not started applying.
// Partially applied workflows need item-by-item reconciliation, never this path.
type ArchiveImport struct {
	Stamp          Stamp             `json:"stamp"`
	Workflow       archives.Workflow `json:"workflow"`
	UploadID       string            `json:"upload_id"`
	Bytes          int64             `json:"bytes"`
	SHA256         string            `json:"sha256"`
	State          string            `json:"state"`
	Checkpoint     int64             `json:"checkpoint"`
	MetadataSHA256 string            `json:"metadata_sha256"`
}

func (i ArchiveImport) Valid() bool {
	w := i.Workflow
	validHash := func(s string) bool { return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == "" }
	return i.Stamp.Valid() && discovery.ValidID(w.ID) && discovery.ValidID(w.OwnerID) &&
		discovery.ValidID(w.RecoveryEpoch) &&
		w.Kind == "IMPORT" &&
		w.Generation > 0 &&
		w.OwnerGeneration > 0 &&
		discovery.ValidID(i.UploadID) &&
		i.Bytes > 0 &&
		i.Bytes <= 32<<30 &&
		validHash(i.SHA256) &&
		validHash(i.MetadataSHA256) &&
		i.Checkpoint >= 0 &&
		i.Checkpoint <= 100000 &&
		(i.State == "VALIDATING" || i.State == "READY_TO_APPLY")
}
func (i ArchiveImport) Destination() archives.Workflow {
	w := i.Workflow
	w.RecoveryEpoch = i.Stamp.Epoch
	return w
}

type ArchiveImportPage struct {
	Stamp Stamp           `json:"stamp"`
	Items []ArchiveImport `json:"items"`
	Next  string          `json:"next,omitempty"`
}
type ArchiveImportCommand struct {
	Action   string                `json:"action"`
	After    string                `json:"after,omitempty"`
	Import   *ArchiveImport        `json:"import,omitempty"`
	Memories *ArchiveImportReceipt `json:"memories,omitempty"`
	Media    *ArchiveImportReceipt `json:"media,omitempty"`
}
type ArchiveImportReceipt struct {
	Import   ArchiveImport `json:"import"`
	Owner    string        `json:"owner"`
	Complete bool          `json:"complete"`
}
type ArchiveImportReply struct {
	Page              *ArchiveImportPage    `json:"page,omitempty"`
	Receipt           *ArchiveImportReceipt `json:"receipt,omitempty"`
	ApplicationOpened bool                  `json:"application_opened"`
}
