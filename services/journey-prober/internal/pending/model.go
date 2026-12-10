// Package pending keeps the exact intent of unfinished synthetic mutations.
// Restarts reconcile existing work; they never create a new measured action
// under an old interval or forget a request whose response may have been lost.
package pending

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"memoryplanet/platform/journey"
)

var (
	ErrState    = errors.New("invalid pending journey state")
	ErrBinding  = errors.New("pending journeys belong to a different configuration")
	ErrPending  = errors.New("journey still has unfinished work")
	ErrConflict = errors.New("pending journey changed concurrently")
)

type Quota struct {
	Committed int64 `json:"committed_bytes"`
	Reserved  int64 `json:"reserved_bytes"`
	Pending   int64 `json:"pending_cleanup_bytes"`
}

type Outcome struct {
	StatusPolls uint32        `json:"status_polls"`
	Measured    bool          `json:"measured"`
	Success     bool          `json:"success"`
	Elapsed     time.Duration `json:"elapsed_ns"`
	Finished    time.Time     `json:"finished"`
}

type Cleanup struct {
	Ordinal     uint64    `json:"ordinal"`
	Kind        string    `json:"kind"`
	ETag        string    `json:"etag"`
	OperationID string    `json:"operation_id"`
	Issued      time.Time `json:"issued"`
}

type Plan struct {
	Revision    uint64           `json:"revision"`
	Scenario    journey.Scenario `json:"scenario"`
	Nonce       string           `json:"nonce"`
	Slot        time.Time        `json:"slot"`
	Created     time.Time        `json:"created"`
	Draft       json.RawMessage  `json:"draft,omitempty"`
	MemoryID    string           `json:"memory_id"`
	MemoryETag  string           `json:"memory_etag"`
	UploadID    string           `json:"upload_id"`
	Quota       *Quota           `json:"quota,omitempty"`
	GrantETag   string           `json:"grant_etag"`
	RevokeETag  string           `json:"revoke_etag"`
	OperationID string           `json:"operation_id"`
	Cleanup     Cleanup          `json:"cleanup"`
	Outcome     *Outcome         `json:"outcome,omitempty"`
	Closed      bool             `json:"closed"`
}

func ValidScenario(s journey.Scenario) bool {
	return s == journey.Publish || s == journey.Upload || s == journey.Access
}
func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
func (p Plan) valid() bool {
	if !ValidScenario(p.Scenario) || !validID(p.Nonce) || p.Revision == 0 || p.Slot.IsZero() ||
		!journey.SlotStart(p.Slot).Equal(p.Slot) || p.Created.Before(p.Slot) || !p.Created.Before(p.Slot.Add(journey.Interval)) ||
		len(p.Draft) > 8192 || len(p.MemoryETag) > 256 || len(p.GrantETag) > 256 || len(p.RevokeETag) > 256 || len(p.Cleanup.ETag) > 256 {
		return false
	}
	for _, id := range []string{p.MemoryID, p.UploadID, p.OperationID, p.Cleanup.OperationID} {
		if id != "" && !validID(id) {
			return false
		}
	}
	if p.Scenario == journey.Access {
		if len(p.Draft) != 0 || p.MemoryID != "" || p.UploadID != "" || p.Quota != nil {
			return false
		}
	} else if !json.Valid(p.Draft) {
		return false
	}
	if p.Quota != nil && (p.Scenario != journey.Upload || p.Quota.Committed < 0 || p.Quota.Reserved < 0 || p.Quota.Pending < 0) {
		return false
	}
	if p.UploadID != "" && (p.MemoryID == "" || p.Quota == nil) {
		return false
	}
	if p.Cleanup.Kind != "" && p.Cleanup.Kind != "trash" && p.Cleanup.Kind != "purge" && p.Cleanup.Kind != "revoke" {
		return false
	}
	if p.Cleanup.Kind != "" && (p.Cleanup.Ordinal == 0 || p.Cleanup.ETag == "" || p.Cleanup.Issued.Before(p.Created)) {
		return false
	}
	if p.Outcome != nil && (p.Outcome.Finished.Before(p.Created) || p.Outcome.Elapsed < 0 ||
		p.Outcome.Success && !p.Outcome.Measured || !p.Outcome.Measured && p.Outcome.Elapsed != 0) {
		return false
	}
	return true
}

// Key is immutable for one intended command, including an unknown response.
// A different cleanup If-Match needs a new, durably stored ordinal and key.
func (p Plan) Key(step string) string {
	return uuid.NewSHA1(uuid.MustParse(p.Nonce), []byte(step)).String()
}
