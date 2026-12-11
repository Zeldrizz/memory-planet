// Package mapread coordinates an optional private index with the authoritative
// map query. It never holds an SQL transaction while making a network request.
package mapread

import (
	"context"
	"math"
	"time"

	wire "memoryplanet/contracts/discovery"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type Repository interface {
	SpatialRevision(context.Context, string) (wire.Revision, error)
	MapCandidates(
		context.Context,
		string,
		memory.Filter,
		memory.Bounds,
		float64,
		securetoken.Keyring,
		*wire.Candidates,
	) ([]memory.MapItem, error)
}

// Scope supplies a repository bound to fresh facts. Its callback completes
// before any index RPC; repositories own their physical SQL root lifetimes.
type Scope func(context.Context, access.Snapshot, []string, func(Repository) error) error
type Access interface {
	Prepare(context.Context, string, []string) (access.Snapshot, error)
	PrepareOwners(context.Context, string, []string) (access.Snapshot, error)
}
type Index interface {
	Candidates(context.Context, wire.CandidateQuery) (wire.Candidates, error)
}
type Service struct {
	Within Scope
	Access Access
	Index  Index
	Keys   securetoken.Keyring
}

func (s Service) Read(
	ctx context.Context,
	actor string,
	f memory.Filter,
	b memory.Bounds,
	zoom float64,
) ([]memory.MapItem, error) {
	if !b.Valid() || math.IsNaN(zoom) || math.IsInf(zoom, 0) {
		return nil, fault.New("invalid_request")
	}
	owner := SingleOwner(actor, f)
	prepare := func() (access.Snapshot, error) {
		if owner != "" {
			return s.Access.PrepareOwners(ctx, actor, []string{owner})
		}
		return s.Access.Prepare(ctx, actor, nil)
	}
	snapshot, err := prepare()
	if err != nil {
		return nil, err
	}
	selected := func(snapshot access.Snapshot) []string {
		if owner != "" {
			return []string{owner}
		}
		owners := make([]string, 0, len(snapshot.Statuses))
		for _, status := range snapshot.Statuses {
			owners = append(owners, status.ID)
		}
		return owners
	}
	var proof *wire.Candidates
	if owner != "" && s.Index != nil {
		var revision wire.Revision
		err = s.Within(
			ctx,
			snapshot,
			selected(snapshot),
			func(repo Repository) error {
				var err error
				revision, err = repo.SpatialRevision(ctx, owner)
				return err
			},
		)
		if err != nil && fault.Code(err) != "resource_not_found" {
			return nil, err
		}
		if err == nil && !revision.Tombstoned {
			query := wire.CandidateQuery{
				Revision: revision,
				Bounds:   wire.Bounds{West: b.West, East: b.East, South: b.South, North: b.North},
			}
			deadline, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
			candidates, e := s.Index.Candidates(deadline, query)
			cancel()
			if e == nil && validCandidates(revision, candidates) {
				proof = &candidates
			}
			// Revocation during the optional RPC is observed before the final SQL read.
			snapshot, err = prepare()
			if err != nil {
				return nil, err
			}
		}
	}
	var out []memory.MapItem
	err = s.Within(ctx, snapshot, selected(snapshot), func(repo Repository) error {
		var e error
		out, e = repo.MapCandidates(ctx, actor, f, b, zoom, s.Keys, proof)
		return e
	})
	return out, err
}
func SingleOwner(actor string, f memory.Filter) string {
	if f.CollectionID != "" {
		return ""
	}
	if f.Owner == "me" {
		if f.AuthorID != "" && f.AuthorID != actor {
			return ""
		}
		if f.AuthorID == actor {
			return actor
		}
		// "My" now includes other owners' collaborative albums.
		return ""
	}
	return f.AuthorID
}
func validCandidates(revision wire.Revision, c wire.Candidates) bool {
	return c.ValidFor(revision)
}

type HTTPIndex struct{ RPC servicehttp.RPC }

func (h HTTPIndex) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	var out wire.Candidates
	err := h.RPC.Call(ctx, "POST", "/internal/v1/candidates", "", q, &out)
	return out, err
}
