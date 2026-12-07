// Package usage composes exact physical counters with authoritative lifecycle
// pages. A changing snapshot is retried, never reported as partial/zero totals.
package usage

import (
	"context"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
)

type Repository interface {
	UsageSnapshot(context.Context, identity.AccountStatus) (wire.Snapshot, error)
	UsageForMemories(context.Context, identity.AccountStatus, int64, []string) (int64, error)
}
type Identity interface {
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Lifecycle interface {
	TrashPage(context.Context, string, wire.TrashQuery) (wire.TrashPage, error)
}

type Service struct {
	Repository Repository
	Identity   Identity
	Memories   Lifecycle
	Epoch      string
}

func (s Service) Read(ctx context.Context, owner string) (wire.Usage, error) {
	for range 2 {
		out, err := s.read(ctx, owner)
		if fault.Code(err) != "version_conflict" {
			return out, err
		}
	}
	return wire.Usage{}, fault.New("dependency_unavailable")
}
func (s Service) read(ctx context.Context, owner string) (wire.Usage, error) {
	status, err := s.Identity.Status(ctx, owner)
	if err != nil {
		return wire.Usage{}, err
	}
	if !upload.Active(status, owner) {
		return wire.Usage{}, fault.New("resource_not_found")
	}
	snapshot, err := s.Repository.UsageSnapshot(ctx, status)
	if err != nil {
		return wire.Usage{}, err
	}
	query := wire.TrashQuery{RecoveryEpoch: s.Epoch}
	for {
		if err = ctx.Err(); err != nil {
			return wire.Usage{}, fault.Wrap("dependency_unavailable", err)
		}
		page, err := s.Memories.TrashPage(ctx, owner, query)
		if err != nil {
			return wire.Usage{}, err
		}
		if err = validatePage(owner, status.Generation, query, page); err != nil {
			return wire.Usage{}, err
		}
		total, err := s.Repository.UsageForMemories(ctx, status, snapshot.Revision, page.IDs)
		if err != nil {
			return wire.Usage{}, err
		}
		if total < 0 || total > snapshot.Usage.CommittedBytes-snapshot.Usage.TrashBytes {
			return wire.Usage{}, fault.New("state_conflict")
		}
		snapshot.Usage.TrashBytes += total
		if page.Next == "" {
			break
		}
		query.Revision = page.Revision
		query.After = page.Next
	}
	fresh, err := s.Identity.Status(ctx, owner)
	if err != nil {
		return wire.Usage{}, err
	}
	if !upload.Active(fresh, owner) || fresh.Generation != status.Generation {
		return wire.Usage{}, fault.New("resource_not_found")
	}
	if _, err = s.Repository.UsageForMemories(ctx, fresh, snapshot.Revision, nil); err != nil {
		return wire.Usage{}, err
	}
	return snapshot.Usage, nil
}
func validatePage(owner string, generation int64, q wire.TrashQuery, p wire.TrashPage) error {
	if p.OwnerID != owner || p.OwnerGeneration != generation || p.RecoveryEpoch != q.RecoveryEpoch ||
		p.Revision < 1 ||
		(q.Revision != 0 && q.Revision != p.Revision) ||
		len(p.IDs) > wire.TrashPageSize {
		return fault.New("state_conflict")
	}
	previous := q.After
	for _, id := range p.IDs {
		if !upload.ValidID(id) || id <= previous {
			return fault.New("state_conflict")
		}
		previous = id
	}
	if p.Next != "" && (len(p.IDs) != wire.TrashPageSize || p.Next != previous) {
		return fault.New("state_conflict")
	}
	return nil
}
