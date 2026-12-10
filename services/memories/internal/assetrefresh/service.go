package assetrefresh

import (
	"context"
	"net/http"
	"time"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/servicehttp"
)

type Repository interface {
	AssetRefreshFence(context.Context, jobs.Job) (wire.Fence, bool, error)
	ApplyAssetRefresh(context.Context, jobs.Job, wire.Result, identity.AccountStatus) error
}
type Authority interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Media interface {
	Read(context.Context, string, wire.ReadyRequest) (wire.ReadyAsset, error)
}
type Service struct {
	Repository Repository
	Identity   Authority
	Media      Media
}

func (s Service) Run(ctx context.Context, job jobs.Job) error {
	notice, err := FromJob(job)
	if err != nil {
		return jobs.PermanentError{Code: "invalid_refresh_request"}
	}
	fence, done, err := s.Repository.AssetRefreshFence(ctx, job)
	if err != nil || done {
		return err
	}
	status, err := s.Identity.Status(ctx, job.OwnerID)
	if err != nil {
		return err
	}
	if status.ID != job.OwnerID || status.State != "ACTIVE" || !status.Provisioned || status.Blocked || status.Generation != fence.OwnerGeneration {
		return jobs.PermanentError{Code: "owner_unavailable"}
	}
	result, err := s.Media.Read(ctx, job.AggregateID, wire.ReadyRequest{OwnerID: job.OwnerID, MemoryID: fence.MemoryID, Generation: fence.AssetGeneration, RecoveryEpoch: notice.Epoch})
	if fault.Code(err) == "resource_not_found" || fault.Code(err) == "state_conflict" {
		return jobs.PermanentError{Code: "asset_obsolete"}
	}
	if err != nil {
		return err
	}
	if result.AssetID != job.AggregateID || result.Generation != notice.Generation || result.Revision < notice.Revision {
		return fault.New("dependency_unavailable")
	}
	physical := wire.Result{Fence: fence, Revision: result.Revision, State: "READY", Descriptor: result.Descriptor.Descriptor}
	if err := attachment.ValidateResult(physical); err != nil {
		return fault.New("dependency_unavailable")
	}
	return s.Repository.ApplyAssetRefresh(ctx, job, physical, status)
}

type HTTPMedia struct{ RPC servicehttp.RPC }

func (c HTTPMedia) Read(ctx context.Context, id string, in wire.ReadyRequest) (wire.ReadyAsset, error) {
	// Link 9c has one 250 ms attempt. Durable job retries are separate
	// executions; this metadata read never adds hidden HTTP retries.
	rpc := c.RPC
	if rpc.Budget <= 0 || rpc.Budget > 250*time.Millisecond {
		rpc.Budget = 250 * time.Millisecond
	}
	if rpc.MaxResponse <= 0 || rpc.MaxResponse > 64<<10 {
		rpc.MaxResponse = 64 << 10
	}
	var out wire.ReadyAsset
	err := rpc.Call(ctx, http.MethodPost, "/internal/v1/assets/"+id+"/ready", "", in, &out)
	return out, err
}
