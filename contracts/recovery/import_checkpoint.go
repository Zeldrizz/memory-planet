package recovery

import (
	"encoding/json"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
)

// ImportMemoryInspection is a private operator request, not a public endpoint.
// It uses canonical source content only to verify the historical admission.
type ImportMemoryInspection struct {
	Stamp         Stamp                        `json:"stamp"`
	Request       archives.ImportMemoryRequest `json:"request"`
	KnownMemoryID string                       `json:"known_memory_id,omitempty"`
}

func (i ImportMemoryInspection) Valid() bool {
	w := i.Request.Workflow
	return i.Stamp.Valid() && w.Kind == "IMPORT" && w.Generation > 0 && w.OwnerGeneration > 0 &&
		discovery.ValidID(w.ID) &&
		discovery.ValidID(w.OwnerID) &&
		discovery.ValidID(w.RecoveryEpoch) &&
		discovery.ValidID(i.Request.Key) &&
		(i.KnownMemoryID == "" || discovery.ValidID(i.KnownMemoryID)) &&
		json.Valid(i.Request.Content)
}
func (i ImportMemoryInspection) Digest() string {
	raw, _ := json.Marshal(i)
	return privacy.HexHash(raw)
}

type ImportMemoryCheckpoint struct {
	AdmissionSHA256   string `json:"admission_sha256"`
	Stamp             Stamp  `json:"stamp"`
	WorkflowID        string `json:"workflow_id"`
	Key               string `json:"key"`
	RequestSHA256     string `json:"request_sha256"`
	Outcome           string `json:"outcome"`
	MemoryID          string `json:"memory_id,omitempty"`
	MemoryGeneration  int64  `json:"memory_generation"`
	CurrentGeneration int64  `json:"current_generation"`
	CurrentState      string `json:"current_state,omitempty"`
	CurrentVersion    int64  `json:"current_version"`
}
type ImportCheckpointCommand struct {
	Continuation *ImportContinuation      `json:"continuation,omitempty"`
	Library      *ImportLibraryInspection `json:"library,omitempty"`
	Budget       *ImportBudgetInspection  `json:"budget,omitempty"`
	File         *ImportFileInspection    `json:"file,omitempty"`
	LogicalFile  *ImportFileCheckpoint    `json:"logical_file,omitempty"`
	Action       string                   `json:"action"`
	Memory       *ImportMemoryInspection  `json:"memory,omitempty"`
}
type ImportCheckpointReply struct {
	Continuation      *ImportContinuationReceipt `json:"continuation,omitempty"`
	Library           *ImportLibraryCheckpoint   `json:"library,omitempty"`
	Budget            *ImportBudgetCheckpoint    `json:"budget,omitempty"`
	File              *ImportFileCheckpoint      `json:"file,omitempty"`
	Memory            *ImportMemoryCheckpoint    `json:"memory,omitempty"`
	ApplicationOpened bool                       `json:"application_opened"`
}
