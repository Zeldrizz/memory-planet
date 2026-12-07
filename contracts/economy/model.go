// Package economy defines original-retention commands and public previews.
package economy

import (
	"time"

	"memoryplanet/contracts/attachments"
)

type Preview struct {
	AssetID          string     `json:"asset_id"`
	Version          int64      `json:"version"`
	State            string     `json:"state"`
	Eligible         bool       `json:"eligible"`
	Reason           string     `json:"reason"`
	OriginalBytes    int64      `json:"original_bytes"`
	RetainedBytes    int64      `json:"retained_bytes"`
	ReclaimableBytes int64      `json:"reclaimable_bytes"`
	VariantID        string     `json:"variant_id"`
	Mime             string     `json:"mime"`
	Width            int        `json:"width"`
	Height           int        `json:"height"`
	ApplyAfter       *time.Time `json:"apply_after"`
}

// A query contains no authority by itself. Only a live owner delegation issued
// to Memories may request this view of the owner's physical metadata.
type Query struct {
	Logical attachments.LogicalStatus `json:"logical"`
}

// Admission is immutable and originates in Memories' If-Match/idempotency
// transaction; Media retrieves it independently before accepting physical work.
type Admission struct {
	ID         string            `json:"id"`
	Fence      attachments.Fence `json:"fence"`
	ManifestID string            `json:"manifest_id"`
	VariantID  string            `json:"variant_id"`
	Version    int64             `json:"version"`
	Cancel     bool              `json:"cancel"`
}

// Receipt distinguishes an applied command from a committed rejection; neither
// a lost response nor a retry can consume a second logical resource version.
type Receipt struct {
	ID            string `json:"id"`
	AdmissionHash string `json:"admission_hash"`
	ErrorCode     string `json:"error_code,omitempty"`
}

type Application struct {
	Admission Admission `json:"admission"`
	State     string    `json:"state"`
}
type Approval struct {
	ID            string `json:"id"`
	AdmissionHash string `json:"admission_hash"`
	Accepted      bool   `json:"accepted"`
}
