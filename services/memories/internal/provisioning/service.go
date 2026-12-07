package provisioning

import (
	"context"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type Identity interface {
	Status(context.Context, string) (wire.AccountStatus, error)
}
type Repository interface {
	Provision(context.Context, wire.ProvisionCommand, wire.AccountStatus) error
}
type Service struct {
	Identity   Identity
	Repository Repository
	Epoch      string
}

func (s Service) Apply(ctx context.Context, command wire.ProvisionCommand) error {
	for _, value := range []string{command.OwnerID, command.WorkflowID, command.RecoveryEpoch} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return fault.New("invalid_request")
		}
	}
	if command.Generation < 1 || command.RecoveryEpoch != s.Epoch {
		return fault.New("state_conflict")
	}
	status, err := s.Identity.Status(ctx, command.OwnerID)
	if err != nil {
		return err
	}
	if status.ID != command.OwnerID || status.Generation != command.Generation || status.Version < 1 ||
		(status.State != "ACTIVE" && status.State != "PENDING_VERIFICATION") {
		return fault.New("state_conflict")
	}
	return s.Repository.Provision(ctx, command, status)
}
