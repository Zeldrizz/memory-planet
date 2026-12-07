package recovery

import (
	"time"

	"memoryplanet/contracts/archives"
)

type ImportWorkflowProof struct {
	MemoryCount   int64  `json:"memory_count"`
	MemorySHA256  string `json:"memory_sha256"`
	FileCount     int64  `json:"file_count"`
	FileSHA256    string `json:"file_sha256"`
	LibraryCount  int64  `json:"library_count"`
	LibrarySHA256 string `json:"library_sha256"`
	BudgetCount   int64  `json:"budget_count"`
	BudgetSHA256  string `json:"budget_sha256"`
}

// ImportContinuation is a source/checkpoint agreement, not an instruction to
// start a worker. Source ZIP access is verified separately by its Media owner.
type ImportContinuation struct {
	Import     ArchiveImport       `json:"import"`
	Phase      string              `json:"phase"`
	ApplyRound int64               `json:"apply_round"`
	ExpiresAt  time.Time           `json:"expires_at"`
	Proof      ImportWorkflowProof `json:"proof"`
}

func (c ImportContinuation) Valid() bool {
	base := c.Import
	state := base.State
	base.State = "READY_TO_APPLY"
	if !base.Valid() || c.ApplyRound < 1 || c.ExpiresAt.IsZero() {
		return false
	}
	if state == "APPLYING" {
		if c.Phase != "IMPORT_APPLY" {
			return false
		}
	} else if state == "PARTIAL" || state == "COMPLETED" {
		if c.Phase != "IMPORT_RETAIN" && c.Phase != "IMPORT_IDLE" {
			return false
		}
	} else {
		return false
	}
	p := c.Proof
	return p.MemoryCount >= 0 && p.MemoryCount <= 100000 && p.FileCount >= 0 && p.FileCount <= 200000 &&
		p.LibraryCount >= 0 &&
		p.LibraryCount <= 30000 &&
		p.BudgetCount == p.MemoryCount &&
		validImportHash(p.MemorySHA256) &&
		validImportHash(p.FileSHA256) &&
		validImportHash(p.LibrarySHA256) &&
		validImportHash(p.BudgetSHA256)
}
func (c ImportContinuation) Destination() archives.Workflow { return c.Import.Destination() }

type ImportContinuationReceipt struct {
	Continuation ImportContinuation `json:"continuation"`
	Owner        string             `json:"owner"`
	Complete     bool               `json:"complete"`
}
type ImportContinuationPage struct {
	Stamp Stamp                `json:"stamp"`
	Items []ImportContinuation `json:"items"`
	Next  string               `json:"next,omitempty"`
}
