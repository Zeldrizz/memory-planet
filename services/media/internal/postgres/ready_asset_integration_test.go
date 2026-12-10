//go:build integration

package postgres_test

import (
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
)

func TestRoutedReadyAssetOwnerGenerationAndEpoch(t *testing.T) {
	f := newMediaOwnedFixture(t, "mp_media_ready", true)
	owner := f.account(t, "shard-b")
	admission, _, _ := f.image(t, owner)
	in := wire.ReadyRequest{OwnerID: owner.ID, MemoryID: admission.Fence.MemoryID, Generation: admission.Fence.AssetGeneration, RecoveryEpoch: f.epoch}
	result, err := f.repository.ReadReadyAsset(t.Context(), admission.Fence.AssetID, in, owner)
	if err != nil || result.AssetID != admission.Fence.AssetID || result.Generation != in.Generation || result.Descriptor.DisplayName != "fixture.png" || result.Descriptor.Kind != "IMAGE" || len(result.Descriptor.Variants) != 2 {
		t.Fatal("ready snapshot unavailable", result, err)
	}
	for _, change := range []func(*wire.ReadyRequest){
		func(r *wire.ReadyRequest) { r.OwnerID = uuid.NewString() },
		func(r *wire.ReadyRequest) { r.MemoryID = uuid.NewString() },
		func(r *wire.ReadyRequest) { r.Generation++ },
		func(r *wire.ReadyRequest) { r.RecoveryEpoch = uuid.NewString() },
	} {
		changed := in
		change(&changed)
		if _, err := f.repository.ReadReadyAsset(t.Context(), admission.Fence.AssetID, changed, owner); err == nil {
			t.Fatal("wrong lineage read ready descriptor", changed)
		}
	}
	deleted := owner
	deleted.State = "DELETED"
	deleted.Generation++
	if _, err := f.repository.ReadReadyAsset(t.Context(), admission.Fence.AssetID, in, deleted); fault.Code(err) != "resource_not_found" {
		t.Fatal("deleted owner read ready descriptor", err)
	}
}
