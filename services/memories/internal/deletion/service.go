package deletion

import (
	"context"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

type Identity interface {
	Status(context.Context, string) (wire.AccountStatus, error)
}
type Repository interface {
	DeleteAccount(
		context.Context,
		wire.DeleteCommand,
		wire.AccountStatus,
		securetoken.Keyring,
	) (wire.DeleteReceipt, error)
}
type Service struct {
	Identity   Identity
	Repository Repository
	Epoch      string
	Keys       securetoken.Keyring
}

func (s Service) Apply(ctx context.Context, command wire.DeleteCommand) (wire.DeleteReceipt, error) {
	var out wire.DeleteReceipt
	for _, id := range []string{command.WorkflowID, command.OwnerID, command.RecoveryEpoch} {
		if !attachment.ValidID(id) {
			return out, fault.New("invalid_request")
		}
	}
	if command.Generation < 1 || command.RecoveryEpoch != s.Epoch {
		return out, fault.New("state_conflict")
	}
	status, err := s.Identity.Status(ctx, command.OwnerID)
	if err != nil {
		return out, err
	}
	if status.ID != command.OwnerID || status.Generation != command.Generation || status.Version < 1 ||
		(status.State != "DELETING" && status.State != "DELETED") {
		return out, fault.New("state_conflict")
	}
	return s.Repository.DeleteAccount(ctx, command, status, s.Keys)
}
