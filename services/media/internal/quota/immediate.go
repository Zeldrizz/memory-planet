package quota

import (
	"context"

	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

// Immediate adapts the pre-routing SQL implementation during staged migration.
// The routed runtime uses durable submission instead. Both adapters share the
// same authority validation and unambiguous transport result.
type Immediate struct {
	Identity   Identity
	Repository interface {
		ApplyQuota(context.Context, wire.Admission, *identity.AccountStatus) (wire.Receipt, error)
	}
}

func (s Immediate) SubmitQuota(ctx context.Context, in wire.Admission) (wire.QuotaSubmission, error) {
	var target *identity.AccountStatus
	if in.Command.Action == "quota.override" {
		status, err := s.Identity.Status(ctx, in.Command.TargetID)
		if err != nil {
			if fault.Code(err) != "resource_not_found" {
				return wire.QuotaSubmission{}, err
			}
		} else {
			if status.ID != in.Command.TargetID {
				return wire.QuotaSubmission{}, fault.New("dependency_unavailable")
			}
			target = &status
		}
	}
	receipt, err := s.Repository.ApplyQuota(ctx, in, target)
	if err != nil {
		return wire.QuotaSubmission{}, err
	}
	return wire.CompletedQuota(wire.CommandReference{ActorID: in.Command.ActorID, ID: in.ID, BindingHash: in.BindingHash}, receipt), nil
}
