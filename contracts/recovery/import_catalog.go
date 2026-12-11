package recovery

import (
	"encoding/json"
	"strconv"
	"strings"

	"memoryplanet/contracts/discovery"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/privacy"
)

// A page contains one bounded admission, not an entire archive manifest.
// Cursor identifies workflow, item ordinal and memory(0)/file(1..1000).
type ImportCatalogEntry struct {
	Budget       *ImportBudgetInspection `json:"budget,omitempty"`
	Stamp        Stamp                   `json:"stamp"`
	Workflow     archives.Workflow       `json:"workflow"`
	Cursor       string                  `json:"cursor"`
	SourceSHA256 string                  `json:"source_sha256"`
	ItemState    string                  `json:"item_state"`
	Stored       bool                    `json:"stored"`
	Memory       *ImportMemoryInspection `json:"memory,omitempty"`
	File         *ImportFileInspection   `json:"file,omitempty"`
}

func (i ImportCatalogEntry) Digest() string { raw, _ := json.Marshal(i); return privacy.HexHash(raw) }

type ImportCatalogPage struct {
	Materialized bool                `json:"materialized"`
	Stamp        Stamp               `json:"stamp"`
	Entry        *ImportCatalogEntry `json:"entry,omitempty"`
}
type ImportCatalogCommand struct {
	Continuation      *ImportContinuation        `json:"continuation,omitempty"`
	Memories          *ImportContinuationReceipt `json:"memories,omitempty"`
	Media             *ImportContinuationReceipt `json:"media,omitempty"`
	Budget            *ImportBudgetInspection    `json:"budget,omitempty"`
	BudgetCheckpoint  *ImportBudgetCheckpoint    `json:"budget_checkpoint,omitempty"`
	Library           *ImportLibraryInspection   `json:"library,omitempty"`
	LibraryCheckpoint *ImportLibraryCheckpoint   `json:"library_checkpoint,omitempty"`
	Action            string                     `json:"action"`
	After             string                     `json:"after,omitempty"`
	Entry             *ImportCatalogEntry        `json:"entry,omitempty"`
	Memory            *ImportMemoryCheckpoint    `json:"memory,omitempty"`
	LogicalFile       *ImportFileCheckpoint      `json:"logical_file,omitempty"`
	PhysicalFile      *ImportFileCheckpoint      `json:"physical_file,omitempty"`
}
type ImportCatalogReply struct {
	Continuations     *ImportContinuationPage    `json:"continuations,omitempty"`
	Continuation      *ImportContinuationReceipt `json:"continuation,omitempty"`
	LibraryPage       *ImportLibraryPage         `json:"library_page,omitempty"`
	Page              *ImportCatalogPage         `json:"page,omitempty"`
	Acknowledged      bool                       `json:"acknowledged"`
	EntrySHA256       string                     `json:"entry_sha256,omitempty"`
	ApplicationOpened bool                       `json:"application_opened"`
}

// ValidAfter enforces exact positions within an item, numeric ordinal order,
// and a fresh first item when moving to another workflow.
func (e ImportCatalogEntry) ValidAfter(after string) bool {
	parse := func(raw string) (string, int64, int, bool) {
		p := strings.Split(raw, ":")
		if len(p) != 3 || !discovery.ValidID(p[0]) {
			return "", 0, 0, false
		}
		n, err := strconv.ParseInt(p[1], 10, 64)
		if err != nil || n < 1 || n > 100000 || strconv.FormatInt(n, 10) != p[1] {
			return "", 0, 0, false
		}
		f, err := strconv.Atoi(p[2])
		return p[0], n, f, err == nil && f >= 0 && f <= 1000 && strconv.Itoa(f) == p[2]
	}
	w, n, f, ok := parse(e.Cursor)
	if !ok || !e.Stamp.Valid() || e.Workflow.ID != w || e.Workflow.Kind != "IMPORT" ||
		e.Workflow.Generation < 1 ||
		e.Workflow.OwnerGeneration < 1 ||
		!discovery.ValidID(e.Workflow.OwnerID) ||
		!discovery.ValidID(e.Workflow.RecoveryEpoch) ||
		len(e.SourceSHA256) != 64 ||
		strings.Trim(e.SourceSHA256, "0123456789abcdef") != "" {
		return false
	}
	if f == 0 {
		if e.Memory == nil || e.File != nil || !e.Memory.Valid() || e.Memory.Stamp != e.Stamp ||
			e.Memory.Request.Workflow != e.Workflow {
			return false
		}
	} else if e.File == nil || e.Memory != nil || !e.File.Valid() || e.File.Stamp != e.Stamp || e.File.Request.Workflow != e.Workflow {
		return false
	}
	switch e.ItemState {
	case "PENDING", "APPLYING", "APPLIED", "FAILED":
	default:
		return false
	}
	if after == "" {
		return n == 1 && f == 0
	}
	pw, pn, pf, valid := parse(after)
	if !valid {
		return false
	}
	return (w > pw && n == 1 && f == 0) || (w == pw && ((n == pn && f == pf+1) || (n == pn+1 && f == 0)))
}
