package recovery

import (
	"strings"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
)

// ArchiveExport binds an already-published result to the current restore. It
// never authorizes rebuilding a ZIP or reading original-namespace objects.
type ArchiveExport struct {
	Stamp    Stamp             `json:"stamp"`
	Workflow archives.Workflow `json:"workflow"`
	Output   archives.Output   `json:"output"`
}

func (e ArchiveExport) Valid() bool {
	w, o := e.Workflow, e.Output
	return e.Stamp.Valid() && discovery.ValidID(w.ID) && discovery.ValidID(w.OwnerID) &&
		discovery.ValidID(w.RecoveryEpoch) &&
		w.Kind == "EXPORT" &&
		w.Generation > 0 &&
		w.OwnerGeneration > 0 &&
		discovery.ValidID(o.ID) &&
		o.Ready &&
		o.Bytes > 0 &&
		o.Bytes <= 32<<30 &&
		len(o.SHA256) == 64 &&
		strings.Trim(o.SHA256, "0123456789abcdef") == ""
}
func (e ArchiveExport) Destination() archives.Workflow {
	w := e.Workflow
	w.RecoveryEpoch = e.Stamp.Epoch
	return w
}

type ArchiveExportPage struct {
	Stamp Stamp           `json:"stamp"`
	Items []ArchiveExport `json:"items"`
	Next  string          `json:"next,omitempty"`
}
type ArchiveExportCommand struct {
	Action   string                `json:"action"`
	After    string                `json:"after,omitempty"`
	Export   *ArchiveExport        `json:"export,omitempty"`
	Memories *ArchiveExportReceipt `json:"memories,omitempty"`
	Media    *ArchiveExportReceipt `json:"media,omitempty"`
}
type ArchiveExportReceipt struct {
	Export   ArchiveExport `json:"export"`
	Owner    string        `json:"owner"`
	Complete bool          `json:"complete"`
}
type ArchiveExportReply struct {
	Page              *ArchiveExportPage    `json:"page,omitempty"`
	Receipt           *ArchiveExportReceipt `json:"receipt,omitempty"`
	ApplicationOpened bool                  `json:"application_opened"`
}
