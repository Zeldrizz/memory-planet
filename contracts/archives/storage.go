package archives

import "memoryplanet/contracts/attachments"

// Temporary storage is admitted by Media independently of the user's normal
// content quota. IDs are opaque; storage keys never cross the Media boundary.
type ReservationRequest struct {
	Workflow
	Bytes int64 `json:"bytes"`
}
type Reservation struct {
	Workflow
	Bytes    int64  `json:"bytes"`
	State    string `json:"state"`
	Released bool   `json:"released"`
}
type SourceRequest struct {
	Workflow
	Slot Slot `json:"slot"`
}
type Source struct {
	PinID         string `json:"pin_id"`
	AssetID       string `json:"asset_id"`
	MemoryID      string `json:"memory_id"`
	Bytes         int64  `json:"bytes"`
	SHA256        string `json:"sha256"`
	MIME          string `json:"mime"`
	Filename      string `json:"filename"`
	SourceQuality string `json:"source_quality"`
	Skipped       string `json:"skipped,omitempty"`
}
type SourceQuery struct {
	Workflow
	PinID string `json:"pin_id"`
}

type EstimateRequest struct {
	Workflow
	Slots []attachments.Fence `json:"slots"`
}
type Estimate struct {
	Bytes int64 `json:"bytes"`
}

type OutputRequest struct {
	Workflow
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}
type Output struct {
	ID     string `json:"id"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
	Ready  bool   `json:"ready"`
}
