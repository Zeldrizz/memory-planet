package storagecheck

import (
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/attachments"
)

func TestQueuedReprocessKeepsPreviousManifestUntilHandoff(t *testing.T) {
	epoch, manifest := uuid.NewString(), uuid.NewString()
	action := wire.Action{
		ID: uuid.NewString(), Kind: "REPROCESS", ManifestID: manifest, NextGeneration: 2,
		Fence: wire.Fence{
			AssetID: uuid.NewString(), UploadID: uuid.NewString(), MemoryID: uuid.NewString(), OwnerID: uuid.NewString(),
			AssetGeneration: 1, MemoryGeneration: 1, OwnerGeneration: 1, RecoveryEpoch: epoch,
		},
	}
	f := action.Fence
	queued := attachment{
		id: f.AssetID, owner: f.OwnerID, memory: f.MemoryID, upload: f.UploadID,
		state: "VERIFYING", generation: 2, memoryGeneration: 1, ownerGeneration: 1, reprocess: &action,
		descriptor: wire.Descriptor{ManifestID: manifest, OriginalAvailable: true, SourceQuality: "ORIGINAL", Retryable: true},
	}
	old := queued
	old.state, old.generation, old.revision, old.reprocess = "READY", 1, 4, nil
	// An unrelated previous manifest cannot be used to authorize the handoff.
	wrong := old
	wrong.descriptor.ManifestID = uuid.NewString()
	if err := reconcileReprocess(&queued, &wrong, epoch); err == nil {
		t.Fatal("reprocess accepted a different manifest")
	}
	if err := reconcileReprocess(&queued, &old, epoch); err != nil {
		t.Fatal(err)
	}
	if old.state != "VERIFYING" || old.generation != 2 || old.descriptor.ManifestID != manifest {
		t.Fatal("queued reprocess did not preserve the previous manifest")
	}
}
