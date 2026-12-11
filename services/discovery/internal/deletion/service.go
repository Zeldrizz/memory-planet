package deletion

import (
	"context"

	"memoryplanet/contracts/discovery"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type Identity interface {
	Status(context.Context, string) (wire.AccountStatus, error)
}
type Repository interface {
	DeleteAccount(context.Context, wire.DeleteCommand) (wire.DeleteReceipt, error)
}
type Service struct {
	Identity   Identity
	Repository Repository
	Epoch      string
}

func (s Service) Apply(ctx context.Context, c wire.DeleteCommand) (wire.DeleteReceipt, error) {
	var out wire.DeleteReceipt
	if !discovery.ValidID(c.OwnerID) || !discovery.ValidID(c.WorkflowID) || c.RecoveryEpoch != s.Epoch ||
		c.Generation < 1 {
		return out, fault.New("invalid_request")
	}
	status, err := s.Identity.Status(ctx, c.OwnerID)
	if err != nil {
		return out, err
	}
	if status.ID != c.OwnerID || status.Generation != c.Generation || status.Version < 1 ||
		(status.State != "DELETING" && status.State != "DELETED") {
		return out, fault.New("state_conflict")
	}
	return s.Repository.DeleteAccount(ctx, c)
}
