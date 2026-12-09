package postgres

import (
	"testing"

	"github.com/google/uuid"
	archive "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/uploads"
)

func TestTransferOwnerSelectionPreservesArchiveSourceUploads(t *testing.T) {
	owner, epoch := uuid.NewString(), uuid.NewString()
	status := identity.AccountStatus{ID: owner}
	workflow := archive.Workflow{ID: uuid.NewString(), OwnerID: owner, Kind: "IMPORT", Generation: 1, OwnerGeneration: 1, RecoveryEpoch: epoch}
	proof := wire.Access{Archive: &workflow}
	proof.Fence.OwnerID = owner
	proof.Fence.UploadID = uuid.NewString()
	proof.Fence.OwnerGeneration = 1
	proof.Fence.RecoveryEpoch = epoch
	if !validTransfer(status, proof) {
		t.Fatal("valid archive upload requires nonexistent memory/asset IDs")
	}
	for _, mutate := range []func(*wire.Access){
		func(p *wire.Access) { p.Archive = nil },
		func(p *wire.Access) { p.Fence.OwnerID = uuid.NewString() },
		func(p *wire.Access) { p.Fence.OwnerGeneration++ },
		func(p *wire.Access) { p.Fence.RecoveryEpoch = uuid.NewString() },
		func(p *wire.Access) { p.Fence.UploadID = "invalid" },
	} {
		changed := proof
		mutate(&changed)
		if validTransfer(status, changed) {
			t.Fatal("invalid upload routing proof accepted")
		}
	}
}
