// Package attachments contains wire descriptions, never storage adapters.
package attachments

// Fence binds a command to one exact logical lifecycle and recovery lineage.
type Fence struct {
	AssetID          string `json:"asset_id"`
	UploadID         string `json:"upload_id"`
	MemoryID         string `json:"memory_id"`
	OwnerID          string `json:"owner_id"`
	AssetGeneration  int64  `json:"asset_generation"`
	MemoryGeneration int64  `json:"memory_generation"`
	OwnerGeneration  int64  `json:"owner_generation"`
	RecoveryEpoch    string `json:"recovery_epoch"`
}

type Reservation struct {
	AssetID       string `json:"asset_id"`
	UploadID      string `json:"upload_id"`
	MemoryID      string `json:"memory_id"`
	OwnerID       string `json:"owner_id"`
	Kind          string `json:"kind"`
	DisplayName   string `json:"display_name"`
	RequestHash   []byte `json:"request_hash"`
	RecoveryEpoch string `json:"recovery_epoch"`
}

type Variant struct {
	ID                string `json:"id"`
	BlobID            string `json:"blob_id"`
	SHA256            string `json:"sha256"`
	Role              string `json:"role"`
	MIME              string `json:"mime"`
	Bytes             int64  `json:"bytes"`
	Width             *int   `json:"width"`
	Height            *int   `json:"height"`
	MetadataSanitized bool   `json:"metadata_sanitized"`
}
type Descriptor struct {
	ManifestID        string    `json:"manifest_id"`
	SourceQuality     string    `json:"source_quality"`
	OriginalAvailable bool      `json:"original_available"`
	Retryable         bool      `json:"retryable"`
	Variants          []Variant `json:"variants"`
}

// Result is the immutable physical outcome. User captions/names are deliberately
// absent: a delayed codec result cannot overwrite a later user edit.
type Result struct {
	Fence       Fence      `json:"fence"`
	Revision    int64      `json:"revision"`
	State       string     `json:"state"`
	Descriptor  Descriptor `json:"descriptor"`
	FailureCode string     `json:"failure_code,omitempty"`
}
type Receipt struct {
	Fence    Fence  `json:"fence"`
	State    string `json:"state"`
	Version  int64  `json:"version"`
	Revision int64  `json:"revision"`
	Terminal bool   `json:"terminal"`
}
type Action struct {
	Reason         string `json:"reason,omitempty"`
	ID             string `json:"id"`
	Fence          Fence  `json:"fence"`
	Kind           string `json:"kind"`
	ManifestID     string `json:"manifest_id,omitempty"`
	NextGeneration int64  `json:"next_generation,omitempty"`
}
type Permission struct {
	Filename   string   `json:"display_name"`
	Fence      Fence    `json:"fence"`
	ManifestID string   `json:"manifest_id,omitempty"`
	Variant    *Variant `json:"variant,omitempty"`
	Owner      bool     `json:"owner"`
}

// ActionReceipt acknowledges an immutable instruction, never a broad permission.
// ACCEPTED means Media durably owns the remaining work; COMPLETE is physical
// completion. OBSOLETE is a terminal generation fence, not permission to revive.
type ActionReceipt struct {
	ID         string `json:"id"`
	ActionHash string `json:"action_hash"`
	State      string `json:"state"`
}

// Follows reports whether a newer physical result can update this slot's state.
func (r Result) Follows(current string) bool {
	next := r.State
	switch current {
	case "AWAITING_UPLOAD":
		return next == "VERIFYING" || next == "PROCESSING" || next == "READY" || next == "FAILED"
	case "VERIFYING":
		return next == "VERIFYING" || next == "PROCESSING" || next == "READY" || next == "FAILED"
	case "PROCESSING":
		return next == "PROCESSING" || next == "READY" || next == "FAILED"
	case "READY":
		return next == "READY"
	case "FAILED":
		return next == "FAILED"
	}
	return false
}
