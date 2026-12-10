package processing

import (
	"context"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type readyAuthorityFunc func(context.Context, string) (identity.AccountStatus, error)

func (f readyAuthorityFunc) Status(ctx context.Context, id string) (identity.AccountStatus, error) {
	return f(ctx, id)
}

type readyRepositoryFunc func(context.Context, string, wire.ReadyRequest, identity.AccountStatus) (wire.ReadyAsset, error)

func (f readyRepositoryFunc) ReadReadyAsset(ctx context.Context, id string, in wire.ReadyRequest, status identity.AccountStatus) (wire.ReadyAsset, error) {
	return f(ctx, id, in, status)
}

func TestReadyReadRefreshesOwnerAuthorityBeforeRepository(t *testing.T) {
	for _, name := range []string{"allowed", "bad-asset", "bad-memory", "old-epoch", "zero-generation", "inactive", "blocked", "unprovisioned", "wrong-owner", "identity-unavailable"} {
		t.Run(name, func(t *testing.T) {
			asset, epoch := uuid.NewString(), uuid.NewString()
			in := wire.ReadyRequest{OwnerID: uuid.NewString(), MemoryID: uuid.NewString(), Generation: 2, RecoveryEpoch: epoch}
			status := identity.AccountStatus{ID: in.OwnerID, State: "ACTIVE", Provisioned: true, Generation: 3, Version: 2}
			var authorityCalls, repositoryCalls int
			switch name {
			case "bad-asset":
				asset = "not-an-id"
			case "bad-memory":
				in.MemoryID = uuid.Nil.String()
			case "old-epoch":
				in.RecoveryEpoch = uuid.NewString()
			case "zero-generation":
				in.Generation = 0
			case "inactive":
				status.State = "DELETED"
			case "blocked":
				status.Blocked = true
			case "unprovisioned":
				status.Provisioned = false
			case "wrong-owner":
				status.ID = uuid.NewString()
			}
			service := ReadyService{Epoch: epoch, Identity: readyAuthorityFunc(func(context.Context, string) (identity.AccountStatus, error) {
				authorityCalls++
				if name == "identity-unavailable" {
					return identity.AccountStatus{}, fault.New("dependency_unavailable")
				}
				return status, nil
			}), Repository: readyRepositoryFunc(func(_ context.Context, id string, request wire.ReadyRequest, proof identity.AccountStatus) (wire.ReadyAsset, error) {
				repositoryCalls++
				if id != asset || request != in || proof != status {
					t.Error("ready read lost current authority")
				}
				return wire.ReadyAsset{AssetID: id, Generation: request.Generation, Revision: 4}, nil
			})}
			out, err := service.Read(t.Context(), asset, in)
			if name == "allowed" {
				if err != nil || repositoryCalls != 1 || authorityCalls != 1 || out.AssetID != asset {
					t.Fatal(out, err)
				}
				return
			}
			if err == nil || repositoryCalls != 0 {
				t.Fatal("untrusted ready read reached storage", err)
			}
			if fault.Code(err) == "invalid_request" && authorityCalls != 0 {
				t.Fatal("malformed read contacted Identity")
			}
		})
	}
}
