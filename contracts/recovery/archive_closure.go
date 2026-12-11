package recovery

import (
	"encoding/json"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
)

// ArchiveClosure is the canonical Archives terminal fence after privacy replay.
// It contains no file keys, source payloads or memory content.
type ArchiveClosure struct {
	Stamp    Stamp             `json:"stamp"`
	Workflow archives.Workflow `json:"workflow"`
	State    string            `json:"state"`
}

func (c ArchiveClosure) Valid() bool {
	w := c.Workflow
	for _, id := range []string{w.ID, w.OwnerID, w.RecoveryEpoch} {
		if !discovery.ValidID(id) {
			return false
		}
	}
	if !c.Stamp.Valid() || w.Generation < 1 || w.OwnerGeneration < 1 ||
		(w.Kind != "IMPORT" && w.Kind != "EXPORT") {
		return false
	}
	// Completed imports may already have released their source ZIP before backup.
	// Closing that workflow preserves imported user content and its report.
	return c.State == "FAILED" || c.State == "CANCELLED" || c.State == "EXPIRED" ||
		(w.Kind == "IMPORT" && c.State == "COMPLETED")
}
func (c ArchiveClosure) Digest() string { raw, _ := json.Marshal(c); return privacy.HexHash(raw) }
func (c ArchiveClosure) Destination() archives.Workflow {
	w := c.Workflow
	w.RecoveryEpoch = c.Stamp.Epoch
	return w
}

type ArchiveClosurePage struct {
	Stamp Stamp            `json:"stamp"`
	Items []ArchiveClosure `json:"items"`
	Next  string           `json:"next,omitempty"`
}
type ArchiveClosureCommand struct {
	Action   string                 `json:"action"`
	After    string                 `json:"after,omitempty"`
	Closure  *ArchiveClosure        `json:"closure,omitempty"`
	Memories *ArchiveClosureReceipt `json:"memories,omitempty"`
	Media    *ArchiveClosureReceipt `json:"media,omitempty"`
}
type ArchiveClosureReceipt struct {
	Closure  ArchiveClosure `json:"closure"`
	Owner    string         `json:"owner"`
	Complete bool           `json:"complete"`
}
type ArchiveClosureReply struct {
	Page              *ArchiveClosurePage    `json:"page,omitempty"`
	Receipt           *ArchiveClosureReceipt `json:"receipt,omitempty"`
	ApplicationOpened bool                   `json:"application_opened"`
}
