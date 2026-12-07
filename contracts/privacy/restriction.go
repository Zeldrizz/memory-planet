package privacy

import (
	"encoding/json"
	"errors"
)

// Restriction is the versioned replay wire vocabulary. Owners implement the
// effects. A reader must reject an unknown action even if its target is absent.
type Restriction struct {
	OwnerID          string `json:"owner_id,omitempty"`
	MemoryID         string `json:"memory_id,omitempty"`
	AssetID          string `json:"asset_id,omitempty"`
	OriginalBlobID   string `json:"original_blob_id,omitempty"`
	VariantID        string `json:"variant_id,omitempty"`
	ManifestID       string `json:"manifest_id,omitempty"`
	EconomyRequestID string `json:"economy_request_id,omitempty"`
	CollectionID     string `json:"collection_id,omitempty"`
	CategoryID       string `json:"category_id,omitempty"`
	ID               string `json:"id,omitempty"`
	GroupID          string `json:"group_id,omitempty"`
	MemberID         string `json:"member_id,omitempty"`
	PeerID           string `json:"peer_id,omitempty"`
	ClearLocation    bool   `json:"clear_location,omitempty"`
}

func (i Intent) Restriction(schema int) (Restriction, error) {
	var out Restriction
	if err := i.Validate(schema); err != nil {
		return out, err
	}
	if err := json.Unmarshal(i.Targets, &out); err != nil {
		return out, errors.New("invalid privacy targets")
	}
	allowedProducer := "memories"
	var ids []string
	switch i.Action {
	case "ACCOUNT_DELETE":
		if out.OwnerID != i.OwnerID {
			return out, errors.New("privacy owner mismatch")
		}
		if i.Producer == "identity" {
			allowedProducer = "identity"
		}
	case "MEMORY_PRIVATE", "MEMORY_TRASH", "MEMORY_PURGE":
		ids = []string{out.MemoryID}
	case "MEDIA_PURGE":
		ids = []string{out.AssetID}
	case "MEDIA_ORIGINAL_PURGE":
		allowedProducer = "media"
		ids = []string{out.AssetID, out.OriginalBlobID, out.VariantID}
		if schema == 2 {
			ids = append(ids, out.ManifestID, out.EconomyRequestID)
		}
	case "COLLECTION_PRIVATE":
		ids = []string{out.CollectionID}
	case "CATEGORY_PRIVATE":
		ids = []string{out.CategoryID}
	case "CATEGORY_DELETE", "GROUP_DELETE":
		ids = []string{out.ID}
	case "MEMBERSHIP_REMOVE":
		ids = []string{out.GroupID, out.MemberID}
	case "PERSON_BLOCK", "PERSON_UNFRIEND":
		ids = []string{out.PeerID}
		if out.PeerID == i.OwnerID {
			return out, errors.New("invalid privacy peer")
		}
	default:
		return out, errors.New("unsupported privacy action")
	}
	if schema == 2 && i.Producer != allowedProducer {
		return out, errors.New("privacy action producer mismatch")
	}
	for _, id := range ids {
		if !validID(id) {
			return out, errors.New("invalid privacy target identifier")
		}
	}
	return out, nil
}
