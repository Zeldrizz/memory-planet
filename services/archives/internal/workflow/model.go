// Package workflow owns import/export orchestration, never another service's
// storage or content entities. All resource references cross explicit ports.
package workflow

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/archives"
)

// Reference carries placement information for a private workflow. A bare ID
// must never trigger discovery across owner shards.
type Reference struct {
	OwnerID string
	ID      string
}

func (r Reference) Valid() bool { return ValidID(r.OwnerID) && ValidID(r.ID) }

type Record struct {
	wire.Proof
	CorrelationID    string
	Admitted         bool
	Phase            string
	Checkpoint       int64
	ReservationBytes int64
	Snapshot         *wire.Snapshot
	ErrorCode        string
	CleanupComplete  bool
}

func (r Record) Reference() Reference { return Reference{OwnerID: r.OwnerID, ID: r.ID} }

type Lease struct {
	Record
	Token string
	Until time.Time
}
type Command struct {
	OwnerID, Key string
	Hash         []byte
}
type Status struct {
	ID              string          `json:"id"`
	State           string          `json:"state"`
	Counts          json.RawMessage `json:"counts"`
	ManifestVersion int             `json:"manifest_version"`
	CreatedAt       time.Time       `json:"created_at"`
	ExpiresAt       *time.Time      `json:"expires_at"`
	ErrorCode       *string         `json:"error_code"`
	Bytes           *int64          `json:"bytes"`
	SHA256          *string         `json:"sha256"`
}

func ValidID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
