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
	Profiles(context.Context, []string) (wire.ProfileBatch, error)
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
	out := Snapshot{Actor: actor, CheckedAt: time.Now()}
	if !validID(actor) || len(extra) > 200 {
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
		active := []string{}
		for _, status := range statuses.Items {
			if !requested[status.ID] || !validStatus(status) {
				return fault.New("dependency_unavailable")
			}
			delete(requested, status.ID)
			out.Statuses = append(out.Statuses, status)
			// An administrator's login block does not revoke sharing with friends.
			if status.State == "ACTIVE" && status.Provisioned {
				active = append(active, status.ID)
			}
		}
		if len(active) > 0 {
			profiles, err := s.Directory.Profiles(ctx, active)
			if err != nil {
				return err
			}
			expected := make(map[string]bool, len(active))
			for _, id := range active {
				expected[id] = true
			}
			for _, profile := range profiles.Items {
				if !expected[profile.ID] || profile.Version < 1 {
					return fault.New("dependency_unavailable")
				}
				delete(expected, profile.ID)
				out.Profiles = append(out.Profiles, profile)
			}
			// Deletion may race the two reads. Fail closed and retry with fresh facts.
			if len(expected) > 0 {
				return fault.New("dependency_unavailable")
			}
		}
		return nil
	}
	for len(ids) > 0 {
		size := min(200, len(ids))
		if err := fetch(ids[:size]); err != nil {
			return out, err
		}
		ids = ids[size:]
	}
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
		if err = fetch(batch); err != nil {
			return out, err
		}
		if len(batch) < 200 {
			break
		}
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
