package attachments

import (
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func actionFixture() Action {
	return Action{ID: uuid.NewString(), Kind: "REPROCESS", ManifestID: uuid.NewString(), NextGeneration: 2,
		Fence: Fence{AssetID: uuid.NewString(), UploadID: uuid.NewString(), MemoryID: uuid.NewString(), OwnerID: uuid.NewString(),
			RecoveryEpoch: uuid.NewString(), AssetGeneration: 1, MemoryGeneration: 1, OwnerGeneration: 1}}
}

func TestActionCannotCrossItsWireLifecycle(t *testing.T) {
	original := actionFixture()
	if !original.Valid() {
		t.Fatal("valid reprocessing rejected")
	}
	for _, change := range []func(*Action){
		func(a *Action) { a.ID = uuid.Nil.String() },
		func(a *Action) { a.Fence.OwnerID = "other" },
		func(a *Action) { a.Fence.RecoveryEpoch = "" },
		func(a *Action) { a.ManifestID = "invalid" },
		func(a *Action) { a.Fence.MemoryGeneration = 0 },
		func(a *Action) { a.Fence.OwnerGeneration = -1 },
		func(a *Action) { a.NextGeneration++ },
		func(a *Action) { a.Kind = "DELETE" },
		func(a *Action) { a.Reason = "EXPIRED" },
		func(a *Action) { a.Fence.AssetGeneration = math.MaxInt64; a.NextGeneration = math.MinInt64 },
	} {
		changed := original
		change(&changed)
		if changed.Valid() {
			t.Fatal("invalid instruction accepted", changed)
		}
	}
	for _, kind := range []string{"DETACH", "CANCEL_UPLOAD"} {
		changed := original
		changed.Kind = kind
		changed.NextGeneration = 0
		if !changed.Valid() {
			t.Fatal("valid terminal action rejected", changed)
		}
	}
	for _, reason := range []string{"", "EXPIRED", "REJECTED"} {
		changed := original
		changed.Kind = "CANCEL_UPLOAD"
		changed.NextGeneration = 0
		changed.Reason = reason
		if !changed.Valid() {
			t.Fatal("valid cancellation rejected", changed)
		}
	}
}

func TestActionReceiptHasOneCanonicalIdentityAndState(t *testing.T) {
	receipt := ActionReceipt{ID: uuid.NewString(), ActionHash: strings.Repeat("a", 64), State: "ACCEPTED"}
	for _, state := range []string{"ACCEPTED", "COMPLETE", "OBSOLETE"} {
		receipt.State = state
		if !receipt.Valid() {
			t.Fatal("valid receipt rejected", receipt)
		}
	}
	for _, change := range []func(*ActionReceipt){
		func(r *ActionReceipt) { r.ID = "" },
		func(r *ActionReceipt) { r.ActionHash = strings.ToUpper(r.ActionHash) },
		func(r *ActionReceipt) { r.ActionHash = "abc" },
		func(r *ActionReceipt) { r.State = "PENDING" },
	} {
		changed := receipt
		change(&changed)
		if changed.Valid() {
			t.Fatal("invalid receipt accepted", changed)
		}
	}
}
