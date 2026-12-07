package recovery

import (
	"encoding/json"
	"errors"
	"math"

	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/privacy"
)

// AttachmentPurge is a monotonic follow-up to the immutable restore graph.
// It cannot change an owner, generation, disposition or surviving attachment.
type AttachmentPurge struct {
	PreviousSHA256 string               `json:"previous_sha256"`
	Resolution     AttachmentResolution `json:"resolution"`
}

func NewAttachmentPurge(previous AttachmentResolution) (AttachmentPurge, error) {
	if !previous.Stamp.Valid() || !previous.Terminal ||
		(previous.Result.State != "CANCELLED" && previous.Result.State != "PURGING") ||
		previous.Result.Revision < 1 || previous.Result.Revision == math.MaxInt64 {
		return AttachmentPurge{}, errors.New("attachment is not pending terminal cleanup")
	}
	raw, err := json.Marshal(previous)
	if err != nil {
		return AttachmentPurge{}, err
	}
	out := AttachmentPurge{PreviousSHA256: privacy.HexHash(raw), Resolution: previous}
	out.Resolution.Result.State = "PURGED"
	out.Resolution.Result.Revision++
	out.Resolution.Result.FailureCode = ""
	out.Resolution.Result.Descriptor = attachments.Descriptor{Variants: []attachments.Variant{}}
	return out, nil
}

type AttachmentPurgePage struct {
	Stamp Stamp                  `json:"stamp"`
	Items []AttachmentResolution `json:"items"`
	Next  string                 `json:"next,omitempty"`
}
