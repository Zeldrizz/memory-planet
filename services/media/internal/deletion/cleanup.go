package deletion

import (
	"context"
	"errors"
	"time"

	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/jobs"
)

type Blob struct{ ID, Key string }
type CleanupPlan struct {
	Complete bool
	Blobs    []Blob
}
type CleanupRepository interface {
	PlanAccountCleanup(context.Context, jobs.Job) (CleanupPlan, error)
	ClaimBlobDelete(context.Context, string, string) (storage.DeleteClaim, error)
	ConfirmAccountBlobDeleted(context.Context, jobs.Job, storage.DeleteClaim) error
	FinishAccountCleanup(context.Context, jobs.Job) (bool, error)
}
type Cleaner struct {
	Safety     storage.DeletionSafety
	Repository CleanupRepository
	Blobs      blob.Store
}

func (c Cleaner) Run(parent context.Context, job jobs.Job) error {
	ctx, cancel := context.WithTimeout(parent, 45*time.Second)
	defer cancel()
	plan, err := c.Repository.PlanAccountCleanup(ctx, job)
	if err != nil || plan.Complete {
		return err
	}
	var failures []error
	for _, object := range plan.Blobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err = c.remove(ctx, job, object); err != nil {
			failures = append(failures, err)
		}
	}
	if len(failures) > 0 {
		return errors.Join(failures...)
	}
	complete, err := c.Repository.FinishAccountCleanup(ctx, job)
	if err != nil {
		return err
	}
	if !complete {
		return fault.New("dependency_unavailable")
	}
	return nil
}
func (c Cleaner) remove(ctx context.Context, job jobs.Job, object Blob) error {
	parts, err := c.Blobs.Multiparts(ctx, object.Key)
	if err != nil {
		return err
	}
	for _, part := range parts {
		if part.Key == object.Key {
			if err = c.Blobs.Abort(ctx, part.Key, part.ID); err != nil {
				return err
			}
		}
	}
	// The permanent claim checks pins and the horizon of previously admitted
	// writes. An aborted multipart cannot release the reservation on its own.
	claim, err := c.Repository.ClaimBlobDelete(ctx, job.OwnerID, object.ID)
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
	return c.Repository.ConfirmAccountBlobDeleted(ctx, job, claim)
}
