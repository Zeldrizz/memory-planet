package attachments

import (
	"encoding/json"
	"time"
)

// Logical status belongs to Memories. Physical diagnostics/private metadata
// remain in Media and are read only for an authenticated owner delegation.
type LogicalStatus struct {
	Fence       Fence     `json:"fence"`
	State       string    `json:"state"`
	Version     int64     `json:"version"`
	UpdatedAt   time.Time `json:"updated_at"`
	FailureCode *string   `json:"failure_code"`
}
type Inspection struct {
	Attempt           int             `json:"attempt"`
	OriginalAvailable bool            `json:"original_available"`
	Metadata          json.RawMessage `json:"metadata"`
}
type ProcessingStatus struct {
	AssetID           string    `json:"asset_id"`
	Phase             string    `json:"phase"`
	Version           int64     `json:"version"`
	Attempt           int       `json:"attempt"`
	UpdatedAt         time.Time `json:"updated_at"`
	Retryable         bool      `json:"retryable"`
	ErrorCode         *string   `json:"error_code"`
	OriginalAvailable bool      `json:"original_available"`
}
