package recovery

import (
	"strings"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/contracts/attachments"
)

func TestLogicalRestoreDigestPreservesLifecycleButAllowsRestrictiveUnpublish(t *testing.T) {
	stamp := Stamp{
		RestoreID:     uuid.NewString(),
		Epoch:         uuid.NewString(),
		SnapshotID:    uuid.NewString(),
		SnapshotEpoch: 1,
		JournalDigest: strings.Repeat("a", 64),
	}
	item := LogicalAttachment{
		Stamp: stamp,
		Fence: attachments.Fence{
			AssetID:          uuid.NewString(),
			OwnerID:          uuid.NewString(),
			MemoryID:         uuid.NewString(),
			AssetGeneration:  1,
			MemoryGeneration: 2,
			OwnerGeneration:  1,
			RecoveryEpoch:    stamp.Epoch,
		},
		Version:     1,
		Kind:        "IMAGE",
		State:       "RESERVED",
		MemoryState: "PUBLISHED",
	}
	if !item.Valid() {
		t.Fatal("valid snapshot rejected")
	}
	before := item.Digest()
	item.MemoryState = "DRAFT"
	if item.Digest() != before {
		t.Fatal("sibling unpublish invalidated a durable response")
	}
	item.MemoryState = "PURGING"
	if item.Digest() == before || !item.Closed() {
		t.Fatal("terminal lifecycle erased from binding")
	}
	item.MemoryState = "DRAFT"
	item.Fence.MemoryGeneration++
	if item.Digest() == before {
		t.Fatal("different lifecycle accepted")
	}
	item.Fence.RecoveryEpoch = uuid.NewString()
	if item.Valid() {
		t.Fatal("mixed epoch accepted")
	}
}
