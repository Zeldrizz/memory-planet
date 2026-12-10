package processing

import (
	"context"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type ReadyRepository interface {
	ReadReadyAsset(context.Context, string, wire.ReadyRequest, identity.AccountStatus) (wire.ReadyAsset, error)
}

type ReadyService struct {
	Repository ReadyRepository
	Identity   OwnerAuthority
	Epoch      string
}

func (s ReadyService) Read(ctx context.Context, id string, in wire.ReadyRequest) (wire.ReadyAsset, error) {
	if !validReadyID(id) || !validReadyID(in.OwnerID) || !validReadyID(in.MemoryID) || in.Generation < 1 || in.RecoveryEpoch != s.Epoch {
		return wire.ReadyAsset{}, fault.New("invalid_request")
	}
	status, err := s.Identity.Status(ctx, in.OwnerID)
	if err != nil {
		return wire.ReadyAsset{}, err
	}
	if status.ID != in.OwnerID || status.State != "ACTIVE" || !status.Provisioned || status.Blocked || status.Generation < 1 {
		return wire.ReadyAsset{}, fault.New("resource_not_found")
	}
	return s.Repository.ReadReadyAsset(ctx, id, in, status)
}

func validReadyID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
