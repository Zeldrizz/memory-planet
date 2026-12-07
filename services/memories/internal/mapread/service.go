// Package mapread coordinates an optional private index with the authoritative
// map query. It never holds an SQL transaction while making a network request.
package mapread

import (
	"context"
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
type Transaction func(context.Context, access.Snapshot, func(Repository) error) error
type Access interface {
	Prepare(context.Context, string, []string) (access.Snapshot, error)
}
type Index interface {
	Candidates(context.Context, wire.CandidateQuery) (wire.Candidates, error)
}
type Service struct {
	Within Transaction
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
	snapshot, err := s.Access.Prepare(ctx, actor, nil)
	if err != nil {
		return nil, err
	}
	owner := SingleOwner(actor, f)
	var proof *wire.Candidates
	if owner != "" && s.Index != nil {
		var revision wire.Revision
		err = s.Within(
			ctx,
			snapshot,
			func(repo Repository) error { var e error; revision, e = repo.SpatialRevision(ctx, owner); return e },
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
			snapshot, err = s.Access.Prepare(ctx, actor, nil)
			if err != nil {
				return nil, err
			}
		}
	}
	var out []memory.MapItem
	err = s.Within(ctx, snapshot, func(repo Repository) error {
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
	if !c.Complete || c.Revision != revision || len(c.IDs) > wire.CandidateLimit {
		return false
	}
	seen := make(map[string]bool, len(c.IDs))
	for _, id := range c.IDs {
		if !wire.ValidID(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

type HTTPIndex struct{ RPC servicehttp.RPC }

func (h HTTPIndex) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	var out wire.Candidates
	err := h.RPC.Call(ctx, "POST", "/internal/v1/candidates", "", q, &out)
	return out, err
}
