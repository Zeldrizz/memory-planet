package quota_test

import (
	"context"
	"errors"
	"testing"

	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/quota"
	"memoryplanet/platform/fault"
)

type stepRepository struct {
	quota.WorkflowRepository
	work       *quota.Work
	claimError error
	released   bool
	prepared   bool
	effects    int
}

func (r *stepRepository) ClaimQuota(context.Context, string) (*quota.Work, error) {
	return r.work, r.claimError
}
func (r *stepRepository) ReleaseQuota(ctx context.Context, _ string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	r.released = true
	return nil
}
func (r *stepRepository) PrepareQuota(context.Context, quota.Work) error {
	r.prepared = true
	return nil
}
func (r *stepRepository) QuotaOverrideReceipt(context.Context, quota.Work) (*wire.Receipt, error) {
	return nil, nil
}
func (r *stepRepository) ApplyQuotaOverride(context.Context, quota.Work, *identity.AccountStatus) (wire.Receipt, error) {
	r.effects++
	return wire.Receipt{}, nil
}

type failingIdentity struct{ err error }

func (a failingIdentity) Status(context.Context, string) (identity.AccountStatus, error) {
	return identity.AccountStatus{}, a.err
}

func TestCoordinatorReleasesUncertainClaimsWithoutCancelledRequestContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	failure := errors.New("commit acknowledgement lost")
	repo := &stepRepository{claimError: failure}
	worked, err := (quota.Coordinator{Repository: repo, Identity: failingIdentity{}}).Once(ctx)
	if worked || !errors.Is(err, failure) || !repo.released {
		t.Fatal("uncertain claim not released independently", worked, err, repo.released)
	}
}
func TestCoordinatorDoesNotApplyTargetWhenIdentityIsUnavailable(t *testing.T) {
	repo := &stepRepository{work: &quota.Work{State: "TARGET", Admission: wire.Admission{Command: wire.Command{TargetID: "owner"}}}}
	worked, err := (quota.Coordinator{Repository: repo, Identity: failingIdentity{err: fault.New("dependency_unavailable")}}).Once(t.Context())
	if !worked || fault.Code(err) != "dependency_unavailable" || repo.effects != 0 || !repo.released {
		t.Fatal(worked, err, repo.effects, repo.released)
	}
}
func TestCoordinatorRejectsInvalidPersistedProjectionCursor(t *testing.T) {
	for _, next := range []int{-1, 1} {
		repo := &stepRepository{work: &quota.Work{State: "PROJECTING", Targets: []string{"primary"}, Next: next}}
		worked, err := (quota.Coordinator{Repository: repo, Identity: failingIdentity{}}).Once(t.Context())
		if !worked || fault.Code(err) != "state_conflict" || !repo.released {
			t.Fatal(worked, err, repo.released)
		}
	}
}
