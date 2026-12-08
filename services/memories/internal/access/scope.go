// Package access prepares fresh identity facts before Memories opens an SQL
// transaction. Its snapshot is request-local and must never be cached.
package access

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
)

type Directory interface {
	Statuses(context.Context, []string) (wire.StatusBatch, error)
}

type Relations interface {
	RelatedSubjects(context.Context, string, string, int) ([]string, error)
}

type Snapshot struct {
	Actor     string
	Statuses  []wire.AccountStatus
	Profiles  []wire.ProfileCard
	CheckedAt time.Time
}

type Service struct {
	Directory Directory
	Relations Relations
}

// Prepare walks related owners in bounded batches. Failure at any point fails
// the whole read; a partially refreshed audience must not produce map counts.
func (s Service) Prepare(ctx context.Context, actor string, extra []string) (Snapshot, error) {
	return s.prepare(ctx, actor, extra, true)
}

// PrepareOwners checks only an explicit command's participants. An unrelated
// friend's Identity shard must not gate a write to the actor's own data.
func (s Service) PrepareOwners(ctx context.Context, actor string, owners []string) (Snapshot, error) {
	return s.prepare(ctx, actor, owners, false)
}

func (s Service) prepare(ctx context.Context, actor string, extra []string, relations bool) (Snapshot, error) {
	out := Snapshot{Actor: actor, CheckedAt: time.Now()}
	if !validID(actor) || (relations && len(extra) > 200) {
		return out, fault.New("invalid_request")
	}
	ids := append([]string{actor}, extra...)
	for _, id := range ids {
		if !validID(id) {
			return out, fault.New("invalid_request")
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	seen := make(map[string]bool)
	fetch := func(batch []string) error {
		fresh := make([]string, 0, len(batch))
		for _, id := range batch {
			if !seen[id] {
				fresh = append(fresh, id)
				seen[id] = true
			}
		}
		if len(fresh) == 0 {
			return nil
		}
		statuses, err := s.Directory.Statuses(ctx, fresh)
		if err != nil {
			return err
		}
		requested := make(map[string]bool, len(fresh))
		for _, id := range fresh {
			requested[id] = true
		}
		for _, status := range statuses.Items {
			if !requested[status.ID] || !validStatus(status) {
				return fault.New("dependency_unavailable")
			}
			delete(requested, status.ID)
			out.Statuses = append(out.Statuses, status)
			// Profiles and access facts come from the same authoritative row.
			// A login block does not revoke sharing with another active actor.
			if status.State == "ACTIVE" && status.Provisioned {
				if status.Handle == "" || status.DisplayName == "" || status.Avatar == "" {
					return fault.New("dependency_unavailable")
				}
				out.Profiles = append(out.Profiles, wire.ProfileCard{
					ID: status.ID, Handle: status.Handle, DisplayName: status.DisplayName,
					Avatar: status.Avatar, Version: status.Version,
				})
			}
		}
		if len(requested) != 0 {
			return fault.New("dependency_unavailable")
		}
		return nil
	}
	if relations {
		after := ""
		for {
			batch, err := s.Relations.RelatedSubjects(ctx, actor, after, 200)
			if err != nil {
				return out, err
			}
			if len(batch) > 200 {
				return out, fault.New("dependency_unavailable")
			}
			for _, id := range batch {
				if !validID(id) || id <= after {
					return out, fault.New("dependency_unavailable")
				}
				after = id
			}
			ids = append(ids, batch...)
			for len(ids) >= 200 {
				if err = fetch(ids[:200]); err != nil {
					return out, err
				}
				ids = ids[200:]
			}
			if len(batch) < 200 {
				break
			}
		}
	}
	for len(ids) > 0 {
		size := min(200, len(ids))
		if err := fetch(ids[:size]); err != nil {
			return out, err
		}
		ids = ids[size:]
	}
	for _, status := range out.Statuses {
		if status.ID == actor && status.State == "ACTIVE" && status.Provisioned && !status.Blocked {
			return out, nil
		}
	}
	return out, fault.New("authentication_required")
}

func validID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func validStatus(status wire.AccountStatus) bool {
	if !validID(status.ID) || status.Version < 1 || status.Generation < 1 || status.AuthVersion < 1 {
		return false
	}
	switch status.State {
	case "ACTIVE", "PENDING_VERIFICATION", "DELETING", "DELETED":
		return true
	}
	return false
}
