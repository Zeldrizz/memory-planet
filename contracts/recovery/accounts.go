package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"strings"

	"memoryplanet/contracts/discovery"
)

// AccountFence carries lifecycle authority only. Credentials, profile fields,
// email, administrator status and account contents never cross this bridge.
type AccountFence struct {
	ID                  string `json:"id"`
	State               string `json:"state"`
	Generation          int64  `json:"generation"`
	Version             int64  `json:"version"`
	ProvisionID         string `json:"provision_id,omitempty"`
	ProvisionGeneration int64  `json:"provision_generation"`
	ProvisionState      string `json:"provision_state,omitempty"`
	DeletionID          string `json:"deletion_id,omitempty"`
	DeletionState       string `json:"deletion_state,omitempty"`
	DeletionReference   string `json:"deletion_reference,omitempty"`
}

func (a AccountFence) Deleted() bool { return a.State == "DELETING" || a.State == "DELETED" }
func (a AccountFence) Valid() bool {
	if !discovery.ValidID(a.ID) || a.Generation < 1 || a.Version < 1 {
		return false
	}
	switch a.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
	default:
		return false
	}
	if a.ProvisionID == "" {
		if a.ProvisionGeneration != 0 || a.ProvisionState != "" {
			return false
		}
	} else {
		if !discovery.ValidID(a.ProvisionID) || a.ProvisionGeneration < 1 ||
			a.ProvisionGeneration > a.Generation {
			return false
		}
		switch a.ProvisionState {
		case "PENDING", "SUCCEEDED", "CANCELLED":
		default:
			return false
		}
		if a.ProvisionState == "PENDING" && (a.Deleted() || a.ProvisionGeneration != a.Generation) {
			return false
		}
	}
	if a.DeletionID == "" {
		return a.DeletionState == "" && a.DeletionReference == ""
	}
	if !discovery.ValidID(a.DeletionID) || !a.Deleted() {
		return false
	}
	if a.DeletionState != "PENDING" && a.DeletionState != "SUCCEEDED" {
		return false
	}
	return a.DeletionReference == "" ||
		(len(a.DeletionReference) == 64 && strings.Trim(a.DeletionReference, "0123456789abcdef") == "")
}

type AccountPage struct {
	Stamp Stamp          `json:"stamp"`
	Items []AccountFence `json:"items"`
	Next  string         `json:"next,omitempty"`
}
type AccountProof struct {
	Stamp  Stamp  `json:"stamp"`
	Count  int64  `json:"count"`
	SHA256 string `json:"sha256"`
}

func (p AccountProof) Valid() bool {
	return p.Stamp.Valid() && p.Count >= 0 && len(p.SHA256) == 64 &&
		strings.Trim(p.SHA256, "0123456789abcdef") == ""
}

type AccountBuilder struct {
	stamp    Stamp
	hash     hash.Hash
	previous string
	count    int64
}

func NewAccountBuilder(stamp Stamp) (*AccountBuilder, error) {
	if !stamp.Valid() {
		return nil, errors.New("invalid account stamp")
	}
	h := sha256.New()
	h.Write([]byte("memoryplanet.restore.accounts.v1\n"))
	raw, _ := json.Marshal(stamp)
	h.Write(raw)
	h.Write([]byte("\n"))
	return &AccountBuilder{stamp: stamp, hash: h}, nil
}
func (b *AccountBuilder) Add(a AccountFence) error {
	if !a.Valid() || a.ID <= b.previous {
		return errors.New("invalid account inventory")
	}
	raw, _ := json.Marshal(a)
	b.hash.Write(raw)
	b.hash.Write([]byte("\n"))
	b.previous = a.ID
	b.count++
	return nil
}
func (b *AccountBuilder) Seal() AccountProof {
	return AccountProof{Stamp: b.stamp, Count: b.count, SHA256: hex.EncodeToString(b.hash.Sum(nil))}
}

type AccountCommand struct {
	Page    *AccountPage  `json:"page,omitempty"`
	Action  string        `json:"action"`
	Stamp   Stamp         `json:"stamp"`
	After   string        `json:"after,omitempty"`
	Account *AccountFence `json:"account,omitempty"`
	Proof   *AccountProof `json:"proof,omitempty"`
}
type AccountReply struct {
	Stamp             Stamp         `json:"stamp"`
	Page              *AccountPage  `json:"page,omitempty"`
	Proof             *AccountProof `json:"proof,omitempty"`
	Acknowledged      bool          `json:"acknowledged"`
	ApplicationOpened bool          `json:"application_opened"`
}
