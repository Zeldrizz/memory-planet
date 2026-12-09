package storage

import (
	"context"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
	"memoryplanet/platform/servicehttp"
)

type CleanupPlan struct {
	Action      wire.Action
	State       string
	BlobIDs     []string
	OriginalKey string
}
type CleanupRepository interface {
	PlanCleanup(context.Context, jobs.Job) (CleanupPlan, error)
	ClaimBlobDelete(context.Context, string, string) (DeleteClaim, error)
	ConfirmBlobDeleted(context.Context, DeleteClaim) error
	CompleteCleanup(context.Context, jobs.Job) error
	ActionReceipt(context.Context, string, string) (wire.ActionReceipt, error)
}
type Cleaner struct {
	Safety     DeletionSafety
	Repository CleanupRepository
	Blobs      blob.Store
	Memories   servicehttp.RPC
}

func (c Cleaner) Handlers() map[string]jobs.Handler {
	return map[string]jobs.Handler{"ATTACHMENT_CLEANUP": c.cleanup, "ACTION_RECEIPT": c.receipt}
}
func (c Cleaner) cleanup(ctx context.Context, job jobs.Job) error {
	plan, err := c.Repository.PlanCleanup(ctx, job)
	if err != nil {
		return err
	}
	if plan.State == "COMPLETE" || plan.State == "OBSOLETE" {
		return nil
	}
	pending, err := c.Blobs.Multiparts(ctx, plan.OriginalKey)
	if err != nil {
		return err
	}
	for _, part := range pending {
		if part.Key == plan.OriginalKey {
			if err = c.Blobs.Abort(ctx, part.Key, part.ID); err != nil {
				return err
			}
		}
	}
	for _, id := range plan.BlobIDs {
		claim, err := c.Repository.ClaimBlobDelete(ctx, plan.Action.Fence.OwnerID, id)
		if err != nil {
			return err
		}
		if c.Safety == nil {
			return fault.New("dependency_unavailable")
		}
		if err = c.Safety.CheckDeletion(ctx, claim); err != nil {
			return err
		}
		if err = c.Blobs.Delete(ctx, claim.Key); err != nil {
			return err
		}
		_, err = c.Blobs.Head(ctx, claim.Key)
		if fault.Code(err) != "resource_not_found" {
			if err != nil {
				return err
			}
			return fault.New("dependency_unavailable")
		}
		if err = c.Repository.ConfirmBlobDeleted(ctx, claim); err != nil {
			return err
		}
	}
	return c.Repository.CompleteCleanup(ctx, job)
}
func (c Cleaner) receipt(ctx context.Context, job jobs.Job) error {
	receipt, err := c.Repository.ActionReceipt(ctx, job.OwnerID, job.AggregateID)
	if err != nil {
		return err
	}
	if receipt.ID != job.AggregateID {
		return fault.New("state_conflict")
	}
	return c.Memories.Call(
		ctx,
		"PUT",
		"/internal/v1/attachment-actions/"+receipt.ID+"/receipt?owner_id="+job.OwnerID,
		"",
		receipt,
		nil,
	)
}
