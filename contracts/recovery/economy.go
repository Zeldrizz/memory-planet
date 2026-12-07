package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"strings"

	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/economy"
	"memoryplanet/contracts/privacy"
)

// EconomyAdmission is the original immutable user command, not a command to
// execute under the new epoch. Only the historical delivery outcome is resolved.
type EconomyAdmission struct {
	Stamp     Stamp             `json:"stamp"`
	Admission economy.Admission `json:"admission"`
}

func (a EconomyAdmission) Valid() bool {
	c := a.Admission
	f := c.Fence
	for _, id := range []string{c.ID, c.ManifestID, f.AssetID, f.OwnerID, f.MemoryID, f.UploadID, f.RecoveryEpoch} {
		if !discovery.ValidID(id) {
			return false
		}
	}
	return a.Stamp.Valid() && c.Version > 0 && f.AssetGeneration > 0 && f.MemoryGeneration > 0 &&
		f.OwnerGeneration > 0 &&
		((c.Cancel && c.VariantID == "") || (!c.Cancel && discovery.ValidID(c.VariantID)))
}
func (a EconomyAdmission) Hash() string {
	raw, _ := json.Marshal(a.Admission)
	return privacy.HexHash(raw)
}

type EconomyResolution struct {
	EconomyAdmission
	Delivered bool            `json:"delivered"`
	Receipt   economy.Receipt `json:"receipt"`
}

func (r EconomyResolution) Valid() bool {
	if !r.EconomyAdmission.Valid() || r.Receipt.ID != r.Admission.ID || r.Receipt.AdmissionHash != r.Hash() {
		return false
	}
	switch r.Receipt.ErrorCode {
	case "", "state_conflict", "resource_not_found":
	default:
		return false
	}
	return r.Delivered || r.Receipt.ErrorCode == "state_conflict"
}

type EconomyPage struct {
	Stamp Stamp              `json:"stamp"`
	Items []EconomyAdmission `json:"items"`
	Next  string             `json:"next,omitempty"`
}
type EconomyProof struct {
	Stamp  Stamp  `json:"stamp"`
	Count  int64  `json:"count"`
	SHA256 string `json:"sha256"`
}

func (p EconomyProof) Valid() bool {
	return p.Stamp.Valid() && p.Count >= 0 && len(p.SHA256) == 64 &&
		strings.Trim(p.SHA256, "0123456789abcdef") == ""
}

type EconomyBuilder struct {
	stamp    Stamp
	hash     hash.Hash
	previous string
	count    int64
}

func NewEconomyBuilder(stamp Stamp) (*EconomyBuilder, error) {
	if !stamp.Valid() {
		return nil, errors.New("invalid economy recovery stamp")
	}
	h := sha256.New()
	h.Write([]byte("memoryplanet.restore.economy.v1\n"))
	raw, _ := json.Marshal(stamp)
	h.Write(raw)
	h.Write([]byte("\n"))
	return &EconomyBuilder{stamp: stamp, hash: h}, nil
}
func (b *EconomyBuilder) Add(id string, r EconomyResolution) error {
	if !r.Valid() || r.Stamp != b.stamp || r.Admission.ID != id || id <= b.previous {
		return errors.New("invalid economy recovery inventory")
	}
	raw, _ := json.Marshal(r)
	b.hash.Write(raw)
	b.hash.Write([]byte("\n"))
	b.previous = id
	b.count++
	return nil
}
func (b *EconomyBuilder) Seal() EconomyProof {
	return EconomyProof{Stamp: b.stamp, Count: b.count, SHA256: hex.EncodeToString(b.hash.Sum(nil))}
}

type EconomyCommand struct {
	Action     string             `json:"action"`
	After      string             `json:"after,omitempty"`
	Admission  *EconomyAdmission  `json:"admission,omitempty"`
	Resolution *EconomyResolution `json:"resolution,omitempty"`
	Proof      *EconomyProof      `json:"proof,omitempty"`
}
type EconomyReply struct {
	Page              *EconomyPage       `json:"page,omitempty"`
	Resolution        *EconomyResolution `json:"resolution,omitempty"`
	Proof             *EconomyProof      `json:"proof,omitempty"`
	Acknowledged      bool               `json:"acknowledged"`
	ApplicationOpened bool               `json:"application_opened"`
}
