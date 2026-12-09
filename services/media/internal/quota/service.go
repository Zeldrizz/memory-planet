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
	SubmitQuota(context.Context, wire.Admission) (wire.QuotaSubmission, error)
}
type Service struct {
	Authority  servicehttp.RPC
	Repository Repository
}

func (s Service) Apply(ctx context.Context, ref wire.CommandReference) (wire.QuotaSubmission, error) {
	var out wire.QuotaSubmission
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
	result, err := s.Repository.SubmitQuota(ctx, admission)
	if err != nil {
		return out, err
	}
	if !result.ValidFor(ref) {
		return out, fault.New("dependency_unavailable")
	}
	return result, nil
}
