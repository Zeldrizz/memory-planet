package mapread

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/securetoken"
)

type accessFixture struct {
	calls, failOn, fullCalls, ownerCalls int
	owners                               []string
}

func (a *accessFixture) snapshot(actor string) (access.Snapshot, error) {
	a.calls++
	if a.calls == a.failOn {
		return access.Snapshot{}, errors.New("identity unavailable")
	}
	return access.Snapshot{Actor: actor}, nil
}
func (a *accessFixture) PrepareOwners(_ context.Context, actor string, owners []string) (access.Snapshot, error) {
	a.ownerCalls++
	a.owners = append([]string{}, owners...)
	return a.snapshot(actor)
}
func (a *accessFixture) Prepare(_ context.Context, actor string, _ []string) (access.Snapshot, error) {
	a.fullCalls++
	return a.snapshot(actor)
}

type repositoryFixture struct {
	revision wire.Revision
	proof    *wire.Candidates
	reads    int
}

func (r *repositoryFixture) SpatialRevision(context.Context, string) (wire.Revision, error) {
	return r.revision, nil
}

func (r *repositoryFixture) MapCandidates(
	_ context.Context,
	_ string,
	_ memory.Filter,
	_ memory.Bounds,
	_ float64,
	_ securetoken.Keyring,
	p *wire.Candidates,
) ([]memory.MapItem, error) {
	r.proof = p
	r.reads++
	return []memory.MapItem{}, nil
}

type indexFunc func(context.Context, wire.CandidateQuery) (wire.Candidates, error)

func (f indexFunc) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	return f(ctx, q)
}
func TestOptionalProjectionNeverKeepsSQLTransactionAcrossRPC(t *testing.T) {
	actor := uuid.NewString()
	revision := wire.Revision{OwnerID: actor, Generation: 1, Revision: 7, RecoveryEpoch: uuid.NewString()}
	for _, scenario := range []string{"complete", "empty", "lag", "incomplete", "budget", "duplicate", "nil-ids", "invalid-id", "unavailable", "identity-revoked", "all-owners"} {
		t.Run(scenario, func(t *testing.T) {
			a := &accessFixture{}
			repo := &repositoryFixture{revision: revision}
			inside := false
			indexCalls := 0
			if scenario == "identity-revoked" {
				a.failOn = 2
			}
			service := Service{
				Access: a,
				Within: func(ctx context.Context, s access.Snapshot, _ []string, fn func(Repository) error) error {
					if inside {
						t.Fatal("nested transaction")
					}
					inside = true
					defer func() { inside = false }()
					return fn(repo)
				},
				Index: indexFunc(func(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
					indexCalls++
					if inside {
						t.Fatal("network call inside SQL transaction")
					}
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) > 250*time.Millisecond {
						t.Fatal("unbounded optional dependency")
					}
					c := wire.Candidates{Revision: revision, Complete: true, IDs: []string{uuid.NewString()}}
					switch scenario {
					case "empty":
						c.IDs = []string{}
					case "lag":
						c.Revision.Revision--
					case "incomplete":
						c.Complete = false
					case "budget":
						c.IDs = make([]string, wire.CandidateLimit+1)
					case "duplicate":
						c.IDs = append(c.IDs, c.IDs[0])
					case "nil-ids":
						c.IDs = nil
					case "invalid-id":
						c.IDs = []string{"invalid"}
					case "unavailable":
						return c, errors.New("offline")
					}
					return c, nil
				}),
			}
			filter := memory.Filter{Owner: "me", AuthorID: actor}
			if scenario == "all-owners" {
				filter.Owner = "all"
				filter.AuthorID = ""
			}
			_, err := service.Read(context.Background(), actor, filter, memory.Bounds{}, -0.18)
			if scenario == "identity-revoked" {
				if err == nil || repo.reads != 0 {
					t.Fatal("failed fresh authorization did not deny read")
				}
				return
			}
			if err != nil || repo.reads != 1 {
				t.Fatal(repo.reads, err)
			}
			wantProof := scenario == "complete" || scenario == "empty"
			if (repo.proof != nil) != wantProof {
				t.Fatal("wrong fallback decision", scenario)
			}
			if scenario == "all-owners" {
				if indexCalls != 0 || a.calls != 1 || a.fullCalls != 1 || a.ownerCalls != 0 {
					t.Fatal("multi-owner query used incomplete protocol")
				}
			} else if indexCalls != 1 || a.calls != 2 || a.fullCalls != 0 || a.ownerCalls != 2 || len(a.owners) != 1 || a.owners[0] != actor {
				t.Fatal(indexCalls, a.calls)
			}
		})
	}
}

func TestPersonalFeedCannotUseSingleOwnerIndex(t *testing.T) {
	actor := uuid.NewString()
	for _, filter := range []memory.Filter{{Owner: "me"}, {Owner: "all"}, {Owner: "me", CollectionID: uuid.NewString()}, {Owner: "friends", AuthorID: actor, CollectionID: uuid.NewString()}} {
		if owner := SingleOwner(actor, filter); owner != "" {
			t.Fatal("co-owned records would be hidden by an incomplete index", filter, owner)
		}
	}
}
