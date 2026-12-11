package usage_test

import (
	"context"
	"sort"
	"testing"

	"github.com/google/uuid"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/media/internal/usage"
	"memoryplanet/platform/fault"
)

type repository struct {
	revision        int64
	snapshots, sums int
	alwaysConflict  bool
}

func (r *repository) UsageSnapshot(context.Context, identity.AccountStatus) (wire.Snapshot, error) {
	r.snapshots++
	return wire.Snapshot{Revision: r.revision, Usage: wire.Usage{CommittedBytes: 10000}}, nil
}

func (r *repository) UsageForMemories(
	_ context.Context,
	_ identity.AccountStatus,
	revision int64,
	ids []string,
) (int64, error) {
	r.sums++
	if revision != r.revision || r.alwaysConflict {
		return 0, fault.New("version_conflict")
	}
	return int64(len(ids) * 5), nil
}

type authority struct{ status identity.AccountStatus }

func (a *authority) Status(context.Context, string) (identity.AccountStatus, error) {
	return a.status, nil
}

type lifecycle struct {
	page  func(wire.TrashQuery) (wire.TrashPage, error)
	calls int
}

func (l *lifecycle) TrashPage(_ context.Context, _ string, q wire.TrashQuery) (wire.TrashPage, error) {
	l.calls++
	return l.page(q)
}
func fixture() (usage.Service, *repository, *authority, *lifecycle) {
	repo := &repository{revision: 1}
	auth := &authority{
		status: identity.AccountStatus{
			ID:          uuid.NewString(),
			Generation:  1,
			Version:     1,
			State:       "ACTIVE",
			Provisioned: true,
		},
	}
	life := &lifecycle{}
	service := usage.Service{Repository: repo, Identity: auth, Memories: life, Epoch: uuid.NewString()}
	return service, repo, auth, life
}
func TestStorageUsageRestartsWholeSnapshotAcrossRemotePages(t *testing.T) {
	service, repo, auth, life := fixture()
	ids := make([]string, wire.TrashPageSize+1)
	for i := range ids {
		ids[i] = uuid.NewString()
	}
	sort.Strings(ids)
	life.page = func(q wire.TrashQuery) (wire.TrashPage, error) {
		p := wire.TrashPage{
			OwnerID:         auth.status.ID,
			OwnerGeneration: 1,
			RecoveryEpoch:   service.Epoch,
			Revision:        9,
		}
		if q.After == "" {
			p.IDs = ids[:wire.TrashPageSize]
			p.Next = p.IDs[len(p.IDs)-1]
		} else {
			p.IDs = ids[wire.TrashPageSize:]
		}
		if life.calls == 2 {
			repo.revision++
		}
		return p, nil
	}
	out, err := service.Read(context.Background(), auth.status.ID)
	if err != nil || out.TrashBytes != int64(len(ids)*5) || repo.snapshots != 2 || life.calls != 4 {
		t.Fatal("mixed snapshots or partial totals", out, repo, life.calls, err)
	}
}
func TestStorageUsageFailsClosedOnUnavailableOrChangingLifecycle(t *testing.T) {
	for _, mode := range []string{"unavailable", "changing", "duplicate", "blocked"} {
		t.Run(mode, func(t *testing.T) {
			service, repo, auth, life := fixture()
			life.page = func(q wire.TrashQuery) (wire.TrashPage, error) {
				if mode == "unavailable" {
					return wire.TrashPage{}, fault.New("dependency_unavailable")
				}
				p := wire.TrashPage{
					OwnerID:         auth.status.ID,
					OwnerGeneration: 1,
					RecoveryEpoch:   service.Epoch,
					Revision:        1,
					IDs:             []string{uuid.NewString()},
				}
				if mode == "changing" {
					repo.alwaysConflict = true
				}
				if mode == "duplicate" {
					p.IDs = append(p.IDs, p.IDs[0])
				}
				if mode == "blocked" {
					auth.status.Blocked = true
				}
				return p, nil
			}
			out, err := service.Read(context.Background(), auth.status.ID)
			expected, calls := "dependency_unavailable", 1
			if mode == "changing" {
				calls = 2
			}
			if mode == "duplicate" {
				expected = "state_conflict"
			}
			if mode == "blocked" {
				expected = "resource_not_found"
			}
			if fault.Code(err) != expected || out != (wire.Usage{}) || life.calls != calls {
				t.Fatal("leaked partial usage or unbounded retries", out, err, life.calls)
			}
		})
	}
}
