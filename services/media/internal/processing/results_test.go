package processing

import (
	"testing"

	wire "memoryplanet/contracts/attachments"
)

func TestResultAcknowledgementBindsIdentityAndLineage(t *testing.T) {
	result := wire.Result{
		Revision: 7,
		Fence: wire.Fence{
			AssetID:          "asset",
			UploadID:         "upload",
			MemoryID:         "memory",
			OwnerID:          "owner",
			RecoveryEpoch:    "epoch",
			AssetGeneration:  2,
			MemoryGeneration: 3,
			OwnerGeneration:  1,
		},
	}
	receipt := wire.Receipt{Fence: result.Fence, Revision: 7}
	if !acceptReceipt(result, receipt) {
		t.Fatal("current receipt rejected")
	}
	receipt.Revision--
	if acceptReceipt(result, receipt) {
		t.Fatal("unapplied revision acknowledged")
	}
	receipt.Terminal = true
	receipt.Fence.AssetGeneration++
	receipt.Fence.MemoryGeneration++
	if !acceptReceipt(result, receipt) {
		t.Fatal("late callback did not terminate")
	}
	mutations := map[string]func(*wire.Receipt){
		"different owner":  func(r *wire.Receipt) { r.Fence.OwnerID = "other" },
		"different asset":  func(r *wire.Receipt) { r.Fence.AssetID = "other" },
		"different memory": func(r *wire.Receipt) { r.Fence.MemoryID = "other" },
		"different upload": func(r *wire.Receipt) { r.Fence.UploadID = "other" },
		"different epoch":  func(r *wire.Receipt) { r.Fence.RecoveryEpoch = "other" },
		"older generation": func(r *wire.Receipt) { r.Fence.AssetGeneration = 1 },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			invalid := receipt
			mutate(&invalid)
			if acceptReceipt(result, invalid) {
				t.Fatal("unrelated terminal receipt accepted")
			}
		})
	}
}
