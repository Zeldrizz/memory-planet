package recovery

import (
	"strings"
	"time"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
)

// ArchiveCandidate contains only canonical workflow and object identities. It
// does not grant access to source paths, archive contents or user memories.
type ArchiveCandidate struct {
	Stamp     Stamp             `json:"stamp"`
	Workflow  archives.Workflow `json:"workflow"`
	State     string            `json:"state"`
	Phase     string            `json:"phase"`
	Version   int64             `json:"version"`
	Admitted  bool              `json:"admitted"`
	ExpiresAt time.Time         `json:"expires_at"`
	SourceID  string            `json:"source_id,omitempty"`
	Bytes     int64             `json:"bytes"`
	SHA256    string            `json:"sha256,omitempty"`
}

func (c ArchiveCandidate) Valid() bool {
	w := c.Workflow
	if !c.Stamp.Valid() || !discovery.ValidID(w.ID) || !discovery.ValidID(w.OwnerID) ||
		!discovery.ValidID(w.RecoveryEpoch) ||
		w.Generation < 1 ||
		w.OwnerGeneration < 1 ||
		c.Version < 1 ||
		c.ExpiresAt.IsZero() ||
		c.Phase == "" {
		return false
	}
	if w.Kind == "EXPORT" {
		if c.State != "PENDING" && c.State != "RUNNING" && c.State != "READY" {
			return false
		}
	} else if w.Kind == "IMPORT" {
		switch c.State {
		case "UPLOADING", "VALIDATING", "READY_TO_APPLY", "APPLYING", "PARTIAL", "COMPLETED":
		default:
			return false
		}
	} else {
		return false
	}
	if c.RequiresSource() {
		return c.Admitted && discovery.ValidID(c.SourceID) && c.Bytes > 0 && c.Bytes <= 32<<30 &&
			len(c.SHA256) == 64 &&
			strings.Trim(c.SHA256, "0123456789abcdef") == ""
	}
	return c.SourceID == "" && c.Bytes == 0 && c.SHA256 == ""
}
func (c ArchiveCandidate) RequiresSource() bool {
	return c.Workflow.Kind == "EXPORT" && c.State == "READY" ||
		c.Workflow.Kind == "IMPORT" && c.State != "UPLOADING"
}

type ArchiveAssessment struct {
	Candidate ArchiveCandidate `json:"candidate"`
	Owner     string           `json:"owner"`
	Source    string           `json:"source"` // VERIFIED, ABSENT, INTERRUPTED
}
type ArchiveDisposition struct {
	Assessment ArchiveAssessment `json:"assessment"`
	Outcome    string            `json:"outcome"` // KEEP, FAILED, EXPIRED
}
type ArchiveCandidatePage struct {
	Stamp Stamp              `json:"stamp"`
	Items []ArchiveCandidate `json:"items"`
	Next  string             `json:"next,omitempty"`
}
type ArchiveAssessmentCommand struct {
	Action     string             `json:"action"`
	After      string             `json:"after,omitempty"`
	Candidate  *ArchiveCandidate  `json:"candidate,omitempty"`
	Assessment *ArchiveAssessment `json:"assessment,omitempty"`
}
type ArchiveAssessmentReply struct {
	Page              *ArchiveCandidatePage `json:"page,omitempty"`
	Assessment        *ArchiveAssessment    `json:"assessment,omitempty"`
	Disposition       *ArchiveDisposition   `json:"disposition,omitempty"`
	ApplicationOpened bool                  `json:"application_opened"`
}
