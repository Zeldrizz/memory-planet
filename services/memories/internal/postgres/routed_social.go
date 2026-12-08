package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

var errSocialChanged = errors.New("owner changed during social page assembly")

type RoutedSocial struct {
	reads     *RoutedReads
	authority access.Service
}

func NewRoutedSocial(router *shards.Router, authority access.Service) (*RoutedSocial, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	if authority.Directory == nil {
		return nil, errors.New("fresh Identity authority required")
	}
	return &RoutedSocial{reads: reads, authority: authority}, nil
}

// Only the actor owns these relationships and library settings. Peer subjects
// are refreshed public Identity projections; their Memories primaries are not
// permission or data sources for the actor's local relationship index.
func (r *RoutedSocial) owner(ctx context.Context, snapshot access.Snapshot, fn func(*Store) error) error {
	if _, err := requestOwners(snapshot, []string{snapshot.Actor}); err != nil {
		return err
	}
	return routedError(r.reads.router.WithOwner(ctx, snapshot.Actor, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		return (&Store{Pool: tx, Epoch: r.reads.router.Catalog().Epoch()}).WithRequest(ctx, snapshot, fn)
	}))
}

func (r *RoutedSocial) ListSocial(ctx context.Context, actor, kind, direction string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	return r.page(ctx, actor, socialSelection{Kind: kind, Direction: direction}, limit, cursor, keys)
}
func (r *RoutedSocial) ListGroupMembers(ctx context.Context, actor, id string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	return r.page(ctx, actor, socialSelection{Kind: "group-members", ID: id}, limit, cursor, keys)
}
func (r *RoutedSocial) PreviewAudience(ctx context.Context, actor, categoryID, memoryID string, proposed []string, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	selection, err := audienceSelection(categoryID, memoryID, proposed)
	if err != nil {
		return paging.Page[json.RawMessage]{}, err
	}
	return r.page(ctx, actor, selection, limit, cursor, keys)
}

// Read at most limit+1 candidates, close SQL, obtain their authoritative facts,
// then recheck the owner revision in a new root. Filtered users do not consume a
// response slot; keep seeking until the page is full or the index is exhausted.
// A revision change restarts the bounded page, never mixes two permission states.
func (r *RoutedSocial) page(ctx context.Context, actor string, selection socialSelection, limit int, cursor string, keys security.Keyring) (paging.Page[json.RawMessage], error) {
	empty := paging.Page[json.RawMessage]{}
	catalog := r.reads.router.Catalog()
	q, err := socialQuery(keys, actor, selection, catalog.Epoch(), catalog.Version(), limit, cursor)
	if err != nil {
		return empty, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	actorFacts, err := r.authority.PrepareOwners(ctx, actor, nil)
	if err != nil {
		return empty, routedError(err)
	}
	revision, after := int64(-1), q.After
	rows := make([]json.RawMessage, 0, q.Limit+1)
	for ctx.Err() == nil {
		var lead []socialCandidate
		current := int64(0)
		seek := q
		seek.After = after
		err = r.owner(ctx, selectedOwnerSnapshot(actorFacts, []string{actor}), func(s *Store) error {
			var err error
			current, err = socialRevision(ctx, s, actor, revision)
			if err != nil {
				return err
			}
			lead, err = s.socialCandidates(ctx, actor, selection, seek)
			return err
		})
		if errors.Is(err, errSocialChanged) {
			revision, after = -1, q.After
			rows = rows[:0]
			continue
		}
		if err != nil {
			return empty, err
		}
		if revision < 0 {
			revision = current
		}
		if len(lead) == 0 {
			return socialPage(keys, q, rows, selection.key())
		}
		peers, ids := make([]string, 0, len(lead)), make([]string, 0, len(lead))
		for _, candidate := range lead {
			if !canonicalID(candidate.key) || !canonicalID(candidate.peer) || (len(ids) > 0 && candidate.key <= ids[len(ids)-1]) {
				return empty, fault.New("dependency_unavailable")
			}
			peers = append(peers, candidate.peer)
			ids = append(ids, candidate.key)
		}
		facts, err := r.authority.PrepareOwners(ctx, actor, peers)
		if err != nil {
			return empty, routedError(err)
		}
		var selected []json.RawMessage
		err = r.owner(ctx, facts, func(s *Store) error {
			if _, err := socialRevision(ctx, s, actor, revision); err != nil {
				return err
			}
			var err error
			switch selection.Kind {
			case "friends", "requests", "blocks":
				selected, err = s.socialRows(ctx, actor, selection.Kind, selection.Direction, seek, ids)
			case "group-members":
				selected, err = s.groupMemberRows(ctx, actor, selection.ID, seek, ids)
			case "category-audience":
				selected, err = s.audienceRows(ctx, actor, selection.ID, "", selection.Proposed, seek, ids)
			case "memory-audience":
				if err = guardMemoryAudience(ctx, s, actor, selection.ID); err == nil {
					selected, err = s.memoryAudienceRows(ctx, actor, selection.ID, seek, ids)
				}
			}
			return err
		})
		if errors.Is(err, errSocialChanged) {
			revision, after = -1, q.After
			rows = rows[:0]
			actorFacts = facts
			continue
		}
		if err != nil {
			return empty, err
		}
		remaining := q.Limit + 1 - len(rows)
		if len(selected) > remaining {
			selected = selected[:remaining]
		}
		rows = append(rows, selected...)
		if len(rows) == q.Limit+1 || len(lead) < q.Limit+1 {
			return socialPage(keys, q, rows, selection.key())
		}
		after = lead[len(lead)-1].key
		actorFacts = facts
	}
	return empty, fault.Wrap("dependency_unavailable", ctx.Err())
}

func socialRevision(ctx context.Context, s *Store, actor string, expected int64) (int64, error) {
	var revision int64
	if err := s.Pool.QueryRow(ctx, `SELECT spatial_revision FROM app.owner_revisions WHERE owner_id=$1 FOR SHARE`, actor).Scan(&revision); err != nil {
		return 0, fault.Wrap("dependency_unavailable", err)
	}
	if expected >= 0 && revision != expected {
		return 0, errSocialChanged
	}
	return revision, nil
}

func (r *RoutedSocial) Friendship(ctx context.Context, actor, id string) (json.RawMessage, error) {
	if !canonicalID(actor) || !canonicalID(id) {
		return nil, fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	facts, err := r.authority.PrepareOwners(ctx, actor, nil)
	if err != nil {
		return nil, routedError(err)
	}
	var value json.RawMessage
	err = r.owner(ctx, facts, func(s *Store) error {
		var err error
		value, err = s.Friendship(ctx, actor, id)
		return err
	})
	return value, err
}
func (r *RoutedSocial) ProfileByID(ctx context.Context, actor, target string) (json.RawMessage, error) {
	if !canonicalID(actor) || !canonicalID(target) {
		return nil, fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	facts, err := r.authority.PrepareOwners(ctx, actor, []string{target})
	if err != nil {
		return nil, routedError(err)
	}
	var value json.RawMessage
	err = r.owner(ctx, facts, func(s *Store) error {
		var err error
		value, err = s.ProfileByID(ctx, actor, target)
		return err
	})
	return value, err
}
func (r *RoutedSocial) FriendPreview(ctx context.Context, actor, id, viewer string) (map[string]any, error) {
	if !canonicalID(actor) || !canonicalID(id) || !canonicalID(viewer) {
		return nil, fault.New("invalid_request")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	facts, err := r.authority.PrepareOwners(ctx, actor, []string{viewer})
	if err != nil {
		return nil, routedError(err)
	}
	var value map[string]any
	err = r.owner(ctx, facts, func(s *Store) error {
		if err := guardMemoryAudience(ctx, s, actor, id); err != nil {
			return err
		}
		var err error
		value, err = s.FriendPreview(ctx, actor, id, viewer)
		return err
	})
	return value, err
}
