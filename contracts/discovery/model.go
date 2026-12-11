// Package discovery defines private candidate indexing contracts. Coordinates
// never cross the public gateway; Memories remains the final read authority.
package discovery

import (
	"math"

	"github.com/google/uuid"
)

const PageSize = 512
const CandidateLimit = 4096

type Revision struct {
	OwnerID       string `json:"owner_id"`
	Generation    int64  `json:"generation"`
	Revision      int64  `json:"revision"`
	Tombstoned    bool   `json:"tombstoned"`
	RecoveryEpoch string `json:"recovery_epoch"`
}
type OwnersPage struct {
	Items []Revision `json:"items"`
	Next  string     `json:"next"`
}
type SnapshotQuery struct {
	Revision      int64  `json:"revision"`
	After         string `json:"after"`
	RecoveryEpoch string `json:"recovery_epoch"`
}
type Point struct {
	ID        string  `json:"id"`
	Longitude float64 `json:"longitude"`
	Latitude  float64 `json:"latitude"`
}
type SnapshotPage struct {
	Revision
	Items []Point `json:"items"`
	Next  string  `json:"next"`
}
type Bounds struct {
	West  float64 `json:"west"`
	East  float64 `json:"east"`
	South float64 `json:"south"`
	North float64 `json:"north"`
}

func (b Bounds) Valid() bool {
	for _, n := range []float64{b.West, b.East, b.South, b.North} {
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return false
		}
	}
	return b.West >= -180 && b.West <= 180 && b.East >= -180 && b.East <= 180 && b.South >= -90 &&
		b.North <= 90 &&
		b.South < b.North
}
func ValidID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}

type CandidateQuery struct {
	Revision
	Bounds Bounds `json:"bounds"`
}
type Candidates struct {
	Revision
	Complete bool     `json:"complete"`
	IDs      []string `json:"ids"`
}

// DeltaSize bounds both revision history and changed-point materialization.
// A gap or an older checkpoint requires an authoritative full snapshot.
const DeltaSize = 128
const HistorySize = 4096

type DeltaQuery struct {
	AfterRevision int64  `json:"after_revision"`
	Generation    int64  `json:"generation"`
	RecoveryEpoch string `json:"recovery_epoch"`
}
type DeltaPage struct {
	Revision
	FromRevision int64    `json:"from_revision"`
	Complete     bool     `json:"complete"`
	ChangedIDs   []string `json:"changed_ids"`
	Items        []Point  `json:"items"`
}

func (q CandidateQuery) Valid() bool {
	return ValidID(q.OwnerID) && q.Generation > 0 && q.Revision.Revision > 0 && !q.Tombstoned && ValidID(q.RecoveryEpoch) && q.Bounds.Valid()
}

// ValidFor rejects incomplete, stale and malformed optional index proofs.
// A valid proof still requires the final authority and ACL check in Memories.
func (c Candidates) ValidFor(revision Revision) bool {
	if !c.Complete || c.Revision != revision || revision.Tombstoned ||
		!ValidID(revision.OwnerID) || !ValidID(revision.RecoveryEpoch) || revision.Generation < 1 || revision.Revision < 1 ||
		c.IDs == nil || len(c.IDs) > CandidateLimit {
		return false
	}
	seen := make(map[string]bool, len(c.IDs))
	for _, id := range c.IDs {
		if !ValidID(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}
