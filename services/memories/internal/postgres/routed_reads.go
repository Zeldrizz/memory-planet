package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedReads keeps owner routing separate from authorization. A placement is
// pinned before the existing request-local Identity and relationship checks run.
// A missing owner never causes a scan of other primaries.
type RoutedReads struct{ router *shards.Router }

func NewRoutedReads(router *shards.Router) (*RoutedReads, error) {
	if router == nil || router.Catalog() == nil || router.Catalog().Service() != "memories" {
		return nil, errors.New("Memories router required")
	}
	return &RoutedReads{router: router}, nil
}

func routedError(err error) error {
	var connection *pgconn.ConnectError
	var network net.Error
	if errors.Is(err, shards.ErrRouteUnavailable) || errors.Is(err, shards.ErrBusy) ||
		errors.Is(err, io.EOF) || errors.Is(err, pgconn.ErrConnClosed) || errors.As(err, &connection) || errors.As(err, &network) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return Translate(err)
}

func canonicalID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

// requestOwners verifies completeness before filtering inactive owners. Missing
// facts are a technical failure, whereas a freshly deleted owner is unreadable.
func requestOwners(snapshot access.Snapshot, owners []string) ([]string, error) {
	if !canonicalID(snapshot.Actor) || time.Since(snapshot.CheckedAt) > 5*time.Second ||
		time.Until(snapshot.CheckedAt) > time.Second {
		return nil, fault.New("dependency_unavailable")
	}
	seen := map[string]bool{}
	active := map[string]bool{}
	actorAllowed := false
	for _, status := range snapshot.Statuses {
		if !canonicalID(status.ID) || seen[status.ID] || status.Generation < 1 ||
			status.Version < 1 || status.AuthVersion < 1 {
			return nil, fault.New("dependency_unavailable")
		}
		switch status.State {
		case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
		default:
			return nil, fault.New("dependency_unavailable")
		}
		seen[status.ID] = true
		active[status.ID] = status.State == "ACTIVE" && status.Provisioned
		if status.ID == snapshot.Actor {
			actorAllowed = active[status.ID] && !status.Blocked
		}
	}
	if !actorAllowed {
		return nil, fault.New("authentication_required")
	}
	owners = append([]string(nil), owners...)
	slices.Sort(owners)
	owners = slices.Compact(owners)
	out := []string{}
	for _, owner := range owners {
		if !canonicalID(owner) {
			return nil, fault.New("invalid_request")
		}
		if !seen[owner] {
			return nil, fault.New("dependency_unavailable")
		}
		if active[owner] {
			out = append(out, owner)
		}
	}
	return out, nil
}

// withOwners accepts at most one SQL batch on one physical primary. Only the
// actor and requested owners are refreshed here; cached foreign subject rows
// cannot enlarge this request's readable audience.
func (r *RoutedReads) withOwners(ctx context.Context, snapshot access.Snapshot, owners []string, fn func(*Store) error) error {
	local := selectedOwnerSnapshot(snapshot, owners)
	return routedError(r.router.WithOwners(ctx, owners, func(ctx context.Context, tx pgx.Tx) error {
		store := &Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}
		return store.WithRequest(ctx, local, fn)
	}))
}

func selectedOwnerSnapshot(snapshot access.Snapshot, owners []string) access.Snapshot {
	selected := map[string]bool{snapshot.Actor: true}
	for _, owner := range owners {
		selected[owner] = true
	}
	local := access.Snapshot{Actor: snapshot.Actor, CheckedAt: snapshot.CheckedAt}
	for _, status := range snapshot.Statuses {
		if selected[status.ID] {
			local.Statuses = append(local.Statuses, status)
		}
	}
	for _, profile := range snapshot.Profiles {
		if selected[profile.ID] {
			local.Profiles = append(local.Profiles, profile)
		}
	}
	return local
}

func (r *RoutedReads) Memory(ctx context.Context, snapshot access.Snapshot, owner, id string) (memory.Record, error) {
	if !canonicalID(id) {
		return memory.Record{}, fault.New("invalid_request")
	}
	owners, err := requestOwners(snapshot, []string{owner})
	if err != nil {
		return memory.Record{}, err
	}
	if len(owners) == 0 {
		return memory.Record{}, fault.New("resource_not_found")
	}
	var result memory.Record
	err = r.withOwners(ctx, snapshot, owners, func(store *Store) error {
		var raw []byte
		err := store.Pool.QueryRow(ctx, `SELECT `+memoryJSON+` FROM app.memories m
            WHERE m.owner_id=$3 AND m.id=$2 AND app.can_view_memory($1,m)`, snapshot.Actor, id, owner).Scan(&raw)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, &result)
	})
	if err != nil {
		return memory.Record{}, err
	}
	return result, nil
}

// RelatedSubjects reads the caller's owner-local relationship index. Duplicated
// participant facts and distributed relationship commands are separate concerns.
func (r *RoutedReads) RelatedSubjects(ctx context.Context, actor, after string, limit int) ([]string, error) {
	if !canonicalID(actor) || (after != "" && !canonicalID(after)) || limit < 1 || limit > 200 {
		return nil, fault.New("invalid_request")
	}
	var result []string
	err := r.router.WithOwner(ctx, actor, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var err error
		result, err = (&Store{Pool: tx, Epoch: r.router.Catalog().Epoch()}).RelatedSubjects(ctx, actor, after, limit)
		return err
	})
	if err != nil {
		return nil, routedError(err)
	}
	return result, nil
}
