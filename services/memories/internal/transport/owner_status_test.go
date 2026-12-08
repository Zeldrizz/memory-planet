package transport

import (
	"context"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type ownerStatusFixture struct {
	status wire.AccountStatus
	err    error
}

func (f ownerStatusFixture) Status(context.Context, string) (wire.AccountStatus, error) {
	return f.status, f.err
}

func TestInternalOwnerStatusBindsFreshFactsToRequestedAccount(t *testing.T) {
	owner := uuid.NewString()
	active := wire.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}
	for _, scenario := range []struct {
		name   string
		change func(*wire.AccountStatus)
	}{
		{"different_owner", func(s *wire.AccountStatus) { s.ID = uuid.NewString() }},
		{"missing_auth_version", func(s *wire.AccountStatus) { s.AuthVersion = 0 }},
		{"unknown_state", func(s *wire.AccountStatus) { s.State = "UNKNOWN" }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			status := active
			scenario.change(&status)
			server := Server{Owners: ownerStatusFixture{status: status}}
			out, err := server.ownerStatus(t.Context(), owner)
			if fault.Code(err) != "dependency_unavailable" || out.ID != "" {
				t.Fatal("untrusted owner facts escaped", out, err)
			}
		})
	}
	server := Server{Owners: ownerStatusFixture{status: active}}
	if out, err := server.ownerStatus(t.Context(), owner); err != nil || out != active {
		t.Fatal(out, err)
	}
	server.Owners = ownerStatusFixture{status: active, err: fault.New("dependency_unavailable")}
	if out, err := server.ownerStatus(t.Context(), owner); fault.Code(err) != "dependency_unavailable" || out.ID != "" {
		t.Fatal(out, err)
	}
}
