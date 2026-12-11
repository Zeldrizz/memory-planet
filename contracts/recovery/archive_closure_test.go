package recovery

import (
	"testing"

	"github.com/google/uuid"

	"memoryplanet/contracts/archives"
)

func TestArchiveClosureRejectsLiveAndUnboundWorkflow(t *testing.T) {
	c := ArchiveClosure{
		Stamp: Stamp{
			RestoreID:     uuid.NewString(),
			Epoch:         uuid.NewString(),
			SnapshotID:    uuid.NewString(),
			SnapshotEpoch: 1,
			JournalDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		State: "CANCELLED",
		Workflow: archives.Workflow{
			ID:              uuid.NewString(),
			OwnerID:         uuid.NewString(),
			Kind:            "IMPORT",
			Generation:      2,
			OwnerGeneration: 1,
			RecoveryEpoch:   uuid.NewString(),
		},
	}
	if !c.Valid() || c.Destination().RecoveryEpoch != c.Stamp.Epoch || c.Destination().ID != c.Workflow.ID {
		t.Fatal("valid closure rejected")
	}
	completed := c
	completed.State = "COMPLETED"
	if !completed.Valid() || completed.Digest() == c.Digest() {
		t.Fatal("completed import must preserve its terminal workflow and bind the changed state")
	}
	for _, change := range []func(*ArchiveClosure){
		func(c *ArchiveClosure) { c.State = "APPLYING" }, func(c *ArchiveClosure) { c.State = "COMPLETED"; c.Workflow.Kind = "EXPORT" },
		func(c *ArchiveClosure) { c.Workflow.Kind = "unknown" }, func(c *ArchiveClosure) { c.Workflow.OwnerID = "invalid" },
		func(c *ArchiveClosure) { c.Workflow.Generation = 0 }, func(c *ArchiveClosure) { c.Stamp.Epoch = "" },
	} {
		bad := c
		change(&bad)
		if bad.Valid() {
			t.Fatal("invalid terminal fence accepted")
		}
		if bad.Digest() == c.Digest() {
			t.Fatal("closure mutation not bound")
		}
	}
}
