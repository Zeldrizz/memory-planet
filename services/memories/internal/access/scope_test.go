package access

import (
	"context"
	"sort"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type directoryFunc func(context.Context, []string) (wire.StatusBatch, error)

func (f directoryFunc) Statuses(ctx context.Context, ids []string) (wire.StatusBatch, error) {
	return f(ctx, ids)
}

type relations []string

func (r relations) RelatedSubjects(_ context.Context, _ string, after string, limit int) ([]string, error) {
	first := sort.SearchStrings(r, after)
	if first < len(r) && r[first] == after {
		first++
	}
	return r[first:min(first+limit, len(r))], nil
}

func active(id string) wire.AccountStatus {
	return wire.AccountStatus{ID: id, State: "ACTIVE", Version: 1, Generation: 1, AuthVersion: 1, Provisioned: true,
		Handle: "synthetic", DisplayName: "Synthetic account", Avatar: "planet-sage"}
}

func TestPrepareCombinesActorAndHundredFriendsInOneCall(t *testing.T) {
	actor := uuid.NewString()
	friends := make(relations, 100)
	for i := range friends {
		friends[i] = uuid.NewString()
	}
	sort.Strings(friends)
	calls := 0
	service := Service{Relations: friends, Directory: directoryFunc(func(_ context.Context, ids []string) (wire.StatusBatch, error) {
		calls++
		result := wire.StatusBatch{}
		for _, id := range ids {
			result.Items = append(result.Items, active(id))
		}
		return result, nil
	})}
	snapshot, err := service.Prepare(context.Background(), actor, []string{actor, friends[0], friends[0]})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(snapshot.Statuses) != 101 || len(snapshot.Profiles) != 101 {
		t.Fatalf("calls=%d statuses=%d profiles=%d", calls, len(snapshot.Statuses), len(snapshot.Profiles))
	}
}

func TestPrepareBoundsAndDeduplicatesAllStatusBatches(t *testing.T) {
	actor := uuid.NewString()
	friends := make(relations, 401)
	for i := range friends {
		friends[i] = uuid.NewString()
	}
	sort.Strings(friends)
	seen := map[string]bool{}
	calls := 0
	service := Service{Relations: friends, Directory: directoryFunc(func(_ context.Context, ids []string) (wire.StatusBatch, error) {
		calls++
		if len(ids) > 200 {
			t.Fatalf("unbounded identity batch: %d", len(ids))
		}
		result := wire.StatusBatch{}
		for _, id := range ids {
			if seen[id] {
				t.Errorf("duplicate owner in another RPC: %s", id)
			}
			seen[id] = true
			result.Items = append(result.Items, active(id))
		}
		return result, nil
	})}
	snapshot, err := service.Prepare(context.Background(), actor, []string{friends[0], friends[200]})
	if err != nil || calls != 3 || len(snapshot.Statuses) != 402 {
		t.Fatalf("calls=%d statuses=%d error=%v", calls, len(snapshot.Statuses), err)
	}
}

func TestPrepareFailsClosedOnIncompleteOrInconsistentFacts(t *testing.T) {
	actor, friend := uuid.NewString(), uuid.NewString()
	for _, scenario := range []string{"missing", "duplicate", "unrequested", "missing-profile"} {
		t.Run(scenario, func(t *testing.T) {
			service := Service{Relations: relations{friend}, Directory: directoryFunc(func(_ context.Context, ids []string) (wire.StatusBatch, error) {
				result := wire.StatusBatch{}
				for _, id := range ids {
					result.Items = append(result.Items, active(id))
				}
				switch scenario {
				case "missing":
					result.Items = result.Items[:1]
				case "duplicate":
					result.Items = append(result.Items, result.Items[0])
				case "unrequested":
					result.Items[0].ID = uuid.NewString()
				case "missing-profile":
					result.Items[0].DisplayName = ""
				}
				return result, nil
			})}
			if _, err := service.Prepare(context.Background(), actor, nil); fault.Code(err) != "dependency_unavailable" {
				t.Fatalf("inconsistent facts accepted: %v", err)
			}
		})
	}
}

func TestPrepareDistinguishesLoginBlockFromFriendsVisibility(t *testing.T) {
	actor, friend := uuid.NewString(), uuid.NewString()
	for _, blocked := range []string{actor, friend} {
		service := Service{Relations: relations{friend}, Directory: directoryFunc(func(_ context.Context, ids []string) (wire.StatusBatch, error) {
			result := wire.StatusBatch{}
			for _, id := range ids {
				item := active(id)
				item.Blocked = id == blocked
				result.Items = append(result.Items, item)
			}
			return result, nil
		})}
		snapshot, err := service.Prepare(context.Background(), actor, nil)
		if blocked == actor {
			if fault.Code(err) != "authentication_required" {
				t.Fatal("blocked actor was accepted", err)
			}
		} else if err != nil || len(snapshot.Profiles) != 2 {
			t.Fatal("friend login block revoked sharing", err)
		}
	}
}

func TestPrepareOwnersDoesNotWalkUnrelatedPeople(t *testing.T) {
	actor, owner := uuid.NewString(), uuid.NewString()
	calls := 0
	service := Service{Directory: directoryFunc(func(_ context.Context, ids []string) (wire.StatusBatch, error) {
		calls++
		if len(ids) != 2 {
			t.Fatal("unexpected command participant set", len(ids))
		}
		out := wire.StatusBatch{}
		for _, id := range ids {
			if id != actor && id != owner {
				t.Fatal("unrelated account gated command")
			}
			out.Items = append(out.Items, active(id))
		}
		return out, nil
	})}
	snapshot, err := service.PrepareOwners(context.Background(), actor, []string{owner, actor, owner})
	if err != nil || calls != 1 || len(snapshot.Statuses) != 2 || len(snapshot.Profiles) != 2 {
		t.Fatal(calls, snapshot, err)
	}
}

func TestPrepareOwnersBatchesAllExplicitParticipants(t *testing.T) {
	actor := uuid.NewString()
	owners := make([]string, 451)
	for i := range owners {
		owners[i] = uuid.NewString()
	}
	seen := map[string]bool{}
	calls := 0
	service := Service{Directory: directoryFunc(func(_ context.Context, ids []string) (wire.StatusBatch, error) {
		calls++
		if len(ids) == 0 || len(ids) > 200 {
			t.Fatalf("invalid RPC batch size %d", len(ids))
		}
		out := wire.StatusBatch{}
		for _, id := range ids {
			if seen[id] {
				t.Fatalf("participant requested twice: %s", id)
			}
			seen[id] = true
			out.Items = append(out.Items, active(id))
		}
		return out, nil
	})}
	snapshot, err := service.PrepareOwners(context.Background(), actor, append(owners, owners[0], actor))
	if err != nil || calls != 3 || len(snapshot.Statuses) != 452 || len(snapshot.Profiles) != 452 {
		t.Fatal(calls, len(snapshot.Statuses), len(snapshot.Profiles), err)
	}
}
