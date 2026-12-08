package uploads

import (
	"bytes"
	"context"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

type Work struct {
	Preparation      wire.Preparation
	State, ErrorCode string
}
type Repository interface {
	UploadPreparation(context.Context, string) (Work, error)
	CompleteUploadBinding(context.Context, wire.Prepared) error
	RejectUpload(context.Context, wire.Preparation, string) error
}
type Media interface {
	Prepare(context.Context, wire.Preparation) (wire.Prepared, error)
}
type Coordinator struct {
	Repository Repository
	Media      Media
}

// Once holds no SQL transaction while calling Media. Unknown outcomes retry the
// exact command. Only a definitive response can release the invisible slot.
func (c Coordinator) Once(ctx context.Context, id string) error {
	work, err := c.Repository.UploadPreparation(ctx, id)
	if err != nil {
		return err
	}
	if work.State != "PENDING" {
		return nil
	}
	receipt, err := c.Media.Prepare(ctx, work.Preparation)
	if err != nil {
		switch fault.Code(err) {
		case "quota_exceeded",
			"rate_limited",
			"payload_too_large",
			"validation_failed",
			"invalid_request",
			"state_conflict":
			return c.Repository.RejectUpload(ctx, work.Preparation, fault.Code(err))
		default:
			return err
		}
	}
	if receipt.Fence != work.Preparation.Fence || !bytes.Equal(receipt.RequestHash, work.Preparation.RequestHash) {
		return fault.New("state_conflict")
	}
	return c.Repository.CompleteUploadBinding(ctx, receipt)
}

// Result is called only after the caller's request admission has committed. No
// internal preparation is a successful browser upload until its slot is bound.
func (c Coordinator) Result(ctx context.Context, id, owner string) (wire.Preparation, error) {
	work, err := c.Repository.UploadPreparation(ctx, id)
	if err != nil {
		return wire.Preparation{}, err
	}
	if work.Preparation.Fence.OwnerID != owner {
		return wire.Preparation{}, fault.New("resource_not_found")
	}
	if work.State == "REJECTED" {
		return wire.Preparation{}, fault.New(work.ErrorCode)
	}
	if work.State == "CANCELLED" {
		return wire.Preparation{}, fault.New("state_conflict")
	}
	if work.State != "BOUND" {
		return wire.Preparation{}, fault.New("dependency_unavailable")
	}
	return work.Preparation, nil
}
