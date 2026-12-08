package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type RoutedActivity struct {
	reads     *RoutedReads
	authority access.Service
}

func NewRoutedActivity(router *shards.Router, authority access.Service) (*RoutedActivity, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if authority.Directory == nil {
		return nil, errors.New("fresh Identity authority required")
	}
	return &RoutedActivity{reads: reads, authority: authority}, nil
}
func activityQuery(keys security.Keyring, actor, owner, id, route string, limit int, cursor string) (paging.Query, error) {
	if !canonicalID(actor) || !canonicalID(owner) || !canonicalID(id) {
		return paging.Query{}, fault.New("invalid_request")
	}
	raw, _ := json.Marshal(struct{ Purpose, Owner, ID, Route string }{"memoryplanet/memory-activity/v1", owner, id, route})
	q, err := paging.Decode(keys, actor, security.HexHash(raw), cursor, limit, time.Now().UTC())
	if err == nil {
		_, _, err = activityPosition(q)
	}
	return q, err
}
func (r *RoutedActivity) owner(ctx context.Context, snapshot access.Snapshot, owner string, fn func(*Store) error) error {
	readable, err := requestOwners(snapshot, []string{owner})
	if err != nil {
		return err
	}
	if len(readable) == 0 {
		return fault.New("resource_not_found")
	}
	return routedError(r.reads.router.WithOwner(ctx, owner, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return (&Store{Pool: tx, Epoch: r.reads.router.Catalog().Epoch()}).WithRequest(ctx, snapshot, fn)
	}))
}

// Public author facts are needed only for rows actually issued on this page.
// SQL closes before Identity is called; the second root verifies both the owner
// revision and the candidate identities before it can return a refreshed name.
func (r *RoutedActivity) ListMemoryActivity(ctx context.Context, actor, owner, id string, limit int, cursor string, keys security.Keyring) (paging.Page[memory.Activity], error) {
	empty := paging.Page[memory.Activity]{}
	q, err := activityQuery(keys, actor, owner, id, r.reads.ownerRouteKey([]string{owner}), limit, cursor)
	if err != nil {
		return empty, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		facts, err := r.authority.PrepareOwners(ctx, actor, []string{owner})
		if err != nil {
			return empty, routedError(err)
		}
		var lead []memory.Activity
		var revision int64
		err = r.owner(ctx, facts, owner, func(store *Store) error {
			var err error
			revision, err = readRevision(ctx, store, owner, -1)
			if err != nil {
				return err
			}
			if err = store.requireReadableMemory(ctx, actor, owner, id); err != nil {
				return err
			}
			lead, err = store.activityRows(ctx, owner, id, q)
			return err
		})
		if err != nil {
			return empty, err
		}
		subjects := []string{owner}
		for _, row := range lead[:min(len(lead), q.Limit)] {
			if row.ActorID != nil {
				if !canonicalID(*row.ActorID) {
					return empty, fault.New("dependency_unavailable")
				}
				subjects = append(subjects, *row.ActorID)
			}
		}
		facts, err = r.authority.PrepareOwners(ctx, actor, subjects)
		if err != nil {
			return empty, routedError(err)
		}
		var rows []memory.Activity
		err = r.owner(ctx, facts, owner, func(store *Store) error {
			if _, err := readRevision(ctx, store, owner, revision); err != nil {
				return err
			}
			if err := store.requireReadableMemory(ctx, actor, owner, id); err != nil {
				return err
			}
			var err error
			rows, err = store.activityRows(ctx, owner, id, q)
			if err == nil && !sameActivityCandidates(lead, rows) {
				return errReadRevisionChanged
			}
			return err
		})
		if errors.Is(err, errReadRevisionChanged) {
			continue
		}
		if err != nil {
			return empty, err
		}
		return projectionPage(keys, q, rows, func(row memory.Activity) string { return row.Key() })
	}
	return empty, fault.Wrap("dependency_unavailable", ctx.Err())
}
func sameActivityCandidates(a, b []memory.Activity) bool {
	return slices.EqualFunc(a, b, func(a, b memory.Activity) bool {
		return a.Key() == b.Key() && (a.ActorID == nil && b.ActorID == nil || a.ActorID != nil && b.ActorID != nil && *a.ActorID == *b.ActorID)
	})
}

func (s *Store) ListMemoryActivity(ctx context.Context, actor, id string, limit int, cursor string, keys security.Keyring) (paging.Page[memory.Activity], error) {
	empty := paging.Page[memory.Activity]{}
	var owner string
	if err := s.Pool.QueryRow(ctx, `SELECT m.owner_id::text FROM app.memories m WHERE m.id=$2 AND app.can_view_memory($1,m)`, actor, id).Scan(&owner); err != nil {
		return empty, Translate(err)
	}
	q, err := activityQuery(keys, actor, owner, id, s.Epoch, limit, cursor)
	if err != nil {
		return empty, err
	}
	rows, err := s.activityRows(ctx, owner, id, q)
	if err != nil {
		return empty, err
	}
	return projectionPage(keys, q, rows, func(row memory.Activity) string { return row.Key() })
}
