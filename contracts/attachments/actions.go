package attachments

import (
	"encoding/hex"
	"strings"

	"github.com/google/uuid"
)

func actionID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

// Valid checks the immutable wire shape. Authorization and the current recovery
// epoch are checked independently by each service before admitting an effect.
func (a Action) Valid() bool {
	f := a.Fence
	for _, id := range []string{a.ID, f.AssetID, f.UploadID, f.OwnerID, f.MemoryID, f.RecoveryEpoch} {
		if !actionID(id) {
			return false
		}
	}
	if f.AssetGeneration < 1 || f.MemoryGeneration < 1 || f.OwnerGeneration < 1 ||
		a.ManifestID != "" && !actionID(a.ManifestID) {
		return false
	}
	if a.Reason != "" && (a.Kind != "CANCEL_UPLOAD" || a.Reason != "EXPIRED" && a.Reason != "REJECTED") {
		return false
	}
	switch a.Kind {
	case "CANCEL_UPLOAD", "DETACH":
		return a.NextGeneration == 0
	case "REPROCESS":
		return a.NextGeneration > f.AssetGeneration && a.NextGeneration == f.AssetGeneration+1
	}
	return false
}

func (r ActionReceipt) Valid() bool {
	hash, err := hex.DecodeString(r.ActionHash)
	return actionID(r.ID) && err == nil && len(hash) == 32 && strings.ToLower(r.ActionHash) == r.ActionHash &&
		(r.State == "ACCEPTED" || r.State == "COMPLETE" || r.State == "OBSOLETE")
}
