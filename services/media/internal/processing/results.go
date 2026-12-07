package processing

import (
	"context"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/servicehttp"
)

type ResultRepository interface {
	PhysicalResult(context.Context, string, string) (wire.Result, error)
}
type OwnerAuthority interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type ResultDelivery struct {
	Repository ResultRepository
	Identity   OwnerAuthority
	Memories   servicehttp.RPC
}

func (d ResultDelivery) Send(ctx context.Context, job jobs.Job) error {
	status, err := d.Identity.Status(ctx, job.OwnerID)
	if err != nil {
		return err
	}
	if status.ID != job.OwnerID || status.State != "ACTIVE" || !status.Provisioned {
		return jobs.PermanentError{Code: "owner_unavailable"}
	}
	out, err := d.Repository.PhysicalResult(ctx, job.OwnerID, job.AggregateID)
	if fault.Code(err) == "resource_not_found" || fault.Code(err) == "state_conflict" {
		return jobs.PermanentError{Code: "asset_obsolete"}
	}
	if err != nil {
		return err
	}
	if out.Fence.OwnerGeneration != status.Generation {
		return jobs.PermanentError{Code: "owner_generation_changed"}
	}
	var receipt wire.Receipt
	if err = d.Memories.Call(
		ctx,
		"POST",
		"/internal/v1/attachments/"+out.Fence.AssetID+":activate",
		"",
		out,
		&receipt,
	); err != nil {
		return err
	}
	if !acceptReceipt(out, receipt) {
		return fault.New("dependency_unavailable")
	}
	return nil
}

// A terminal receipt acknowledges that this exact asset lineage is obsolete.
// It may report the newer logical generation which superseded our callback.
func acceptReceipt(result wire.Result, receipt wire.Receipt) bool {
	expected, actual := result.Fence, receipt.Fence
	if !receipt.Terminal {
		return actual == expected && receipt.Revision >= result.Revision
	}
	return actual.AssetID == expected.AssetID && actual.UploadID == expected.UploadID &&
		actual.MemoryID == expected.MemoryID && actual.OwnerID == expected.OwnerID &&
		actual.RecoveryEpoch == expected.RecoveryEpoch &&
		actual.AssetGeneration >= expected.AssetGeneration &&
		actual.MemoryGeneration >= expected.MemoryGeneration &&
		actual.OwnerGeneration >= expected.OwnerGeneration
}
