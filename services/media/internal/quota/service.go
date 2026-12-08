package quota

import (
	"bytes"
	"context"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Repository interface {
	ApplyQuota(context.Context, wire.Admission, *identity.AccountStatus) (wire.Receipt, error)
}
type Service struct {
	Identity   Identity
	Authority  servicehttp.RPC
	Repository Repository
}

func (s Service) Apply(ctx context.Context, ref wire.CommandReference) (wire.Receipt, error) {
	var out wire.Receipt
	actor, actorErr := uuid.Parse(ref.ActorID)
	id, err := uuid.Parse(ref.ID)
	if err != nil || id == uuid.Nil || id.String() != ref.ID || len(ref.BindingHash) != 32 ||
		actorErr != nil || actor == uuid.Nil || actor.String() != ref.ActorID {
		return out, fault.New("invalid_request")
	}
	var admission wire.Admission
	if err = s.Authority.Call(
		ctx,
		"GET",
		"/internal/v1/admin/commands/"+ref.ID+"?actor="+ref.ActorID,
		"",
		nil,
		&admission,
	); err != nil {
		return out, err
	}
	if admission.ID != ref.ID || admission.Command.ActorID != ref.ActorID || !bytes.Equal(admission.BindingHash, ref.BindingHash) {
		return out, fault.New("idempotency_conflict")
	}
	if admission.Command.Action != "quota.override" && admission.Command.Action != "quota.default" {
		return out, fault.New("operation_not_allowed")
	}
	var target *identity.AccountStatus
	if admission.Command.Action == "quota.override" {
		status, err := s.Identity.Status(ctx, admission.Command.TargetID)
		if err != nil {
			if fault.Code(err) != "resource_not_found" {
				return out, err
			}
			// Absence is an authoritative command outcome, not a transient
			// dependency failure. Persist its receipt for the Identity ledger.
		} else {
			if status.ID != admission.Command.TargetID {
				return out, fault.New("dependency_unavailable")
			}
			target = &status
		}
	}
	return s.Repository.ApplyQuota(ctx, admission, target)
}
