package workflow

import (
	"context"
	"testing"

	"memoryplanet/platform/fault"
)

type misdirectedClaim struct {
	Repository
	lease  *Lease
	claims int
}

func (r *misdirectedClaim) Claim(context.Context, Reference) (*Lease, error) {
	r.claims++
	return r.lease, nil
}

func TestConcreteStepRejectsOwnerlessOrMisdirectedLease(t *testing.T) {
	ref := Reference{OwnerID: admissionOwner, ID: admissionID}
	for _, missing := range []Reference{{ID: ref.ID}, {OwnerID: ref.OwnerID}} {
		repository := &misdirectedClaim{}
		advanced, err := (Coordinator{Repository: repository}).Step(t.Context(), missing)
		if advanced || fault.Code(err) != "invalid_request" || repository.claims != 0 {
			t.Fatal("ownerless concrete step reached the repository", advanced, err)
		}
	}
	for _, change := range []string{"owner", "workflow"} {
		repository := &misdirectedClaim{lease: &Lease{}}
		repository.lease.OwnerID, repository.lease.ID = ref.OwnerID, ref.ID
		if change == "owner" {
			repository.lease.OwnerID = "747eb600-8ea4-485c-a3a1-cd49a550df18"
		} else {
			repository.lease.ID = "747eb600-8ea4-485c-a3a1-cd49a550df18"
		}
		advanced, err := (Coordinator{Repository: repository}).Step(t.Context(), ref)
		if advanced || fault.Code(err) != "dependency_unavailable" || repository.claims != 1 {
			t.Fatal("misdirected lease reached an external participant", advanced, err)
		}
	}
}
