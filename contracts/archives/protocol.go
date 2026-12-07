// Package archives defines versioned internal workflow and snapshot messages.
// These are wire descriptions, not a shared archive/domain implementation.
package archives

import (
	"encoding/json"
	"time"

	"memoryplanet/contracts/attachments"
)

type Workflow struct {
	ID              string `json:"id"`
	OwnerID         string `json:"owner_id"`
	Kind            string `json:"kind"`
	Generation      int64  `json:"generation"`
	OwnerGeneration int64  `json:"owner_generation"`
	RecoveryEpoch   string `json:"recovery_epoch"`
}
type Proof struct {
	Workflow
	State     string    `json:"state"`
	Closed    bool      `json:"closed"`
	ExpiresAt time.Time `json:"expires_at"`
}
type CloseReceipt struct {
	Workflow
	Closed   bool `json:"closed"`
	Complete bool `json:"complete"`
}
type Snapshot struct {
	Workflow
	At       time.Time       `json:"at"`
	Revision int64           `json:"revision"`
	Count    int64           `json:"count"`
	Library  json.RawMessage `json:"library"`
}
type Slot struct {
	Fence       attachments.Fence      `json:"fence"`
	Version     int64                  `json:"version"`
	State       string                 `json:"state"`
	Kind        string                 `json:"kind"`
	DisplayName string                 `json:"display_name"`
	Caption     string                 `json:"caption"`
	Descriptor  attachments.Descriptor `json:"descriptor"`
}
type SnapshotItem struct {
	Ordinal          int64           `json:"ordinal"`
	MemoryID         string          `json:"memory_id"`
	MemoryGeneration int64           `json:"memory_generation"`
	Item             json.RawMessage `json:"item"`
	Slots            []Slot          `json:"slots"`
}
type SnapshotPage struct {
	Items []SnapshotItem `json:"items"`
	Next  int64          `json:"next"`
}
type SnapshotQuery struct {
	Workflow
	After int64 `json:"after"`
}
type InclusionQuery struct {
	Workflow
	MemoryID string `json:"memory_id"`
	AssetID  string `json:"asset_id,omitempty"`
}
type Inclusion struct {
	Allowed bool `json:"allowed"`
}
