package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/google/uuid"

	"memoryplanet/contracts/attachments"
)

// Stamp binds offline owner exchanges to the same restore and current journal.
type Stamp struct {
	SnapshotID    string `json:"snapshot_id"`
	SnapshotEpoch int64  `json:"snapshot_epoch"`
	RestoreID     string `json:"restore_id"`
	Epoch         string `json:"epoch"`
	JournalDigest string `json:"journal_digest"`
}

func (s Stamp) Valid() bool {
	for _, raw := range []string{s.RestoreID, s.Epoch, s.SnapshotID} {
		id, err := uuid.Parse(raw)
		if err != nil || id == uuid.Nil || id.String() != raw {
			return false
		}
	}
	return s.SnapshotEpoch > 0 && len(s.JournalDigest) == 64 &&
		strings.Trim(s.JournalDigest, "0123456789abcdef") == ""
}

type LogicalAttachment struct {
	Stamp             Stamp             `json:"stamp"`
	Fence             attachments.Fence `json:"fence"`
	State             string            `json:"state"`
	Version           int64             `json:"version"`
	PhysicalRevision  int64             `json:"physical_revision"`
	Kind              string            `json:"kind"`
	Terminal          bool              `json:"terminal"`
	OwnerDeleted      bool              `json:"owner_deleted"`
	MemoryState       string            `json:"memory_state"`
	OriginalForbidden bool              `json:"original_forbidden"`
}

func (a LogicalAttachment) Closed() bool {
	return a.Terminal || a.OwnerDeleted || a.MemoryState == "PURGING" || a.MemoryState == "PURGED"
}
func (a LogicalAttachment) Valid() bool {
	if !a.Stamp.Valid() || a.Fence.RecoveryEpoch != a.Stamp.Epoch || a.Version < 1 ||
		a.PhysicalRevision < 0 ||
		a.Fence.AssetGeneration < 1 ||
		a.Fence.MemoryGeneration < 1 ||
		a.Fence.OwnerGeneration < 1 {
		return false
	}
	for _, raw := range []string{a.Fence.AssetID, a.Fence.MemoryID, a.Fence.OwnerID} {
		id, err := uuid.Parse(raw)
		if err != nil || id == uuid.Nil || id.String() != raw {
			return false
		}
	}
	if a.Fence.UploadID != "" {
		id, err := uuid.Parse(a.Fence.UploadID)
		if err != nil || id == uuid.Nil || id.String() != a.Fence.UploadID {
			return false
		}
	}
	switch a.Kind {
	case "IMAGE", "VIDEO", "AUDIO", "ATTACHMENT":
	default:
		return false
	}
	switch a.State {
	case "RESERVED",
		"AWAITING_UPLOAD",
		"VERIFYING",
		"PROCESSING",
		"READY",
		"FAILED",
		"CANCELLED",
		"PURGING",
		"PURGED":
	default:
		return false
	}
	switch a.MemoryState {
	case "DRAFT", "PUBLISHED", "TRASHED", "PURGING", "PURGED":
	default:
		return false
	}
	return true
}
func (a LogicalAttachment) Digest() string {
	// Applying an earlier sibling can unpublish a contentless memory while
	// this attachment is still being reconciled. That restrictive publication
	// change does not alter its lifecycle or invalidate an already durable reply.
	if a.MemoryState == "PUBLISHED" {
		a.MemoryState = "DRAFT"
	}
	raw, _ := json.Marshal(a)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type AttachmentResolution struct {
	// Continuation describes the pre-restore lifecycle. INTERRUPTED authorizes
	// planning a new upload, never reviving the old transfer or its credentials.
	Continuation  string             `json:"continuation,omitempty"`
	Stamp         Stamp              `json:"stamp"`
	RequestDigest string             `json:"request_digest"`
	Result        attachments.Result `json:"result"`
	Terminal      bool               `json:"terminal"`
}
type AttachmentPage struct {
	Stamp Stamp               `json:"stamp"`
	Items []LogicalAttachment `json:"items"`
	Next  string              `json:"next,omitempty"`
}

type AttachmentCommand struct {
	Purge      *AttachmentPurge      `json:"purge,omitempty"`
	Action     string                `json:"action"`
	Graph      *AttachmentGraph      `json:"graph,omitempty"`
	After      string                `json:"after,omitempty"`
	Logical    *LogicalAttachment    `json:"logical,omitempty"`
	Resolution *AttachmentResolution `json:"resolution,omitempty"`
}
type AttachmentReply struct {
	Purge             *AttachmentPurge      `json:"purge,omitempty"`
	PurgePage         *AttachmentPurgePage  `json:"purge_page,omitempty"`
	Graph             *AttachmentGraph      `json:"graph,omitempty"`
	GraphVerified     bool                  `json:"graph_verified"`
	Page              *AttachmentPage       `json:"page,omitempty"`
	Resolution        *AttachmentResolution `json:"resolution,omitempty"`
	Acknowledged      bool                  `json:"acknowledged"`
	ApplicationOpened bool                  `json:"application_opened"`
}
