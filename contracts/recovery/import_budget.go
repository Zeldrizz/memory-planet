package recovery

import (
	"encoding/json"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/privacy"
)

type ImportBudgetInspection struct {
	Stamp   Stamp                        `json:"stamp"`
	Request archives.ImportBudgetRequest `json:"request"`
}

func (i ImportBudgetInspection) Digest() string {
	raw, _ := json.Marshal(i)
	return privacy.HexHash(raw)
}

// No filenames or content are copied into recovery receipts.
type ImportBudgetCheckpoint struct {
	Stamp             Stamp             `json:"stamp"`
	Workflow          archives.Workflow `json:"workflow"`
	ItemKey           string            `json:"item_key"`
	InspectionSHA256  string            `json:"inspection_sha256"`
	HistoricalSHA256  string            `json:"historical_sha256"`
	DestinationSHA256 string            `json:"destination_sha256"`
	Files             []string          `json:"files"`
	RemainingBefore   int64             `json:"remaining_before"`
	Present           bool              `json:"present"`
}
