package recovery

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/contracts/attachments"
	"memoryplanet/contracts/economy"
)

func TestEconomyResolutionCannotInventAnAcceptance(t *testing.T) {
	s := Stamp{
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		JournalDigest: strings.Repeat("a", 64),
	}
	a := EconomyAdmission{
		Stamp: s,
		Admission: economy.Admission{
			ID:         uuid.NewString(),
			Version:    3,
			Cancel:     true,
			ManifestID: uuid.NewString(),
			Fence: attachments.Fence{
				AssetID:          uuid.NewString(),
				OwnerID:          uuid.NewString(),
				MemoryID:         uuid.NewString(),
				UploadID:         uuid.NewString(),
				RecoveryEpoch:    uuid.NewString(),
				AssetGeneration:  2,
				OwnerGeneration:  1,
				MemoryGeneration: 1,
			},
		},
	}
	r := EconomyResolution{
		EconomyAdmission: a,
		Receipt: economy.Receipt{
			ID:            a.Admission.ID,
			AdmissionHash: a.Hash(),
			ErrorCode:     "state_conflict",
		},
	}
	if !r.Valid() {
		t.Fatal("valid never-delivered outcome rejected")
	}
	r.Receipt.ErrorCode = ""
	if r.Valid() {
		t.Fatal("never-delivered acceptance admitted")
	}
	r.Delivered = true
	if !r.Valid() {
		t.Fatal("delivered receipt rejected")
	}
	b, err := NewEconomyBuilder(s)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.Add(a.Admission.ID, r); err != nil {
		t.Fatal(err)
	}
	proof := b.Seal()
	if !proof.Valid() || proof.Count != 1 {
		t.Fatal("invalid proof")
	}
	if b.Add(a.Admission.ID, r) == nil {
		t.Fatal("duplicate command in inventory")
	}
	changed := r
	changed.Admission.Version++
	if changed.Valid() {
		t.Fatal("receipt not bound to original admission")
	}
	changed = r
	changed.Receipt.ErrorCode = "dependency_unavailable"
	if changed.Valid() {
		t.Fatal("transient failure certified as a committed outcome")
	}
	foreign := s
	foreign.Epoch = uuid.NewString()
	b, _ = NewEconomyBuilder(foreign)
	if b.Add(a.Admission.ID, r) == nil {
		t.Fatal("foreign epoch accepted")
	}
}
