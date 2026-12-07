package recovery

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/contracts/attachments"
)

func TestAttachmentGraphBindsReceiptOrderContentAndRestore(t *testing.T) {
	stamp := Stamp{
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		JournalDigest: strings.Repeat("a", 64),
	}
	result := AttachmentResolution{
		Stamp:         stamp,
		RequestDigest: strings.Repeat("b", 64),
		Terminal:      true,
		Result: attachments.Result{
			Fence: attachments.Fence{
				AssetID:          uuid.NewString(),
				OwnerID:          uuid.NewString(),
				MemoryID:         uuid.NewString(),
				AssetGeneration:  2,
				MemoryGeneration: 1,
				OwnerGeneration:  1,
				RecoveryEpoch:    stamp.Epoch,
			},
			Revision:   1,
			State:      "CANCELLED",
			Descriptor: attachments.Descriptor{Variants: []attachments.Variant{}},
		},
	}
	newGraph := func(s Stamp) *AttachmentGraphBuilder {
		t.Helper()
		g, err := NewAttachmentGraph(s)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	a := newGraph(stamp)
	empty := a.Seal()
	if !empty.Valid() || empty.Count != 0 {
		t.Fatal("empty graph not bound")
	}
	if err := a.Add(result.Result.Fence.AssetID, result.RequestDigest, result); err != nil {
		t.Fatal(err)
	}
	saved := a.Seal()
	if saved == empty || saved.Count != 1 {
		t.Fatal("receipt not included")
	}
	if err := a.Add(result.Result.Fence.AssetID, result.RequestDigest, result); err == nil {
		t.Fatal("duplicate receipt accepted")
	}
	if a.Seal() != saved {
		t.Fatal("rejected input modified graph")
	}
	b := newGraph(stamp)
	changed := result
	changed.Result.Revision++
	if err := b.Add(changed.Result.Fence.AssetID, changed.RequestDigest, changed); err != nil {
		t.Fatal(err)
	}
	if b.Seal() == saved {
		t.Fatal("changed physical result not bound")
	}
	other := stamp
	other.JournalDigest = strings.Repeat("c", 64)
	c := newGraph(other)
	if c.Seal() == empty {
		t.Fatal("journal not bound")
	}
	if err := c.Add(result.Result.Fence.AssetID, result.RequestDigest, result); err == nil {
		t.Fatal("mixed journal accepted")
	}
	exposed := result
	exposed.Result.Descriptor.OriginalAvailable = true
	if err := newGraph(stamp).Add(exposed.Result.Fence.AssetID, exposed.RequestDigest, exposed); err == nil {
		t.Fatal("terminal content accepted")
	}
}
