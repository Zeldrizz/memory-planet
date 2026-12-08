package transport

import (
	"context"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

// A fresh response must describe the requested owner. Routing by an unchecked
// response ID would silently turn an upstream mix-up into a different read.
func (s *Server) ownerStatus(ctx context.Context, owner string) (wire.AccountStatus, error) {
	if _, err := resourceID(owner); err != nil {
		return wire.AccountStatus{}, err
	}
	status, err := s.Owners.Status(ctx, owner)
	if err != nil {
		return wire.AccountStatus{}, err
	}
	if status.ID != owner || status.Generation < 1 || status.Version < 1 || status.AuthVersion < 1 {
		return wire.AccountStatus{}, fault.New("dependency_unavailable")
	}
	switch status.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
		return status, nil
	default:
		return wire.AccountStatus{}, fault.New("dependency_unavailable")
	}
}
