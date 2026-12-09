package postgres

import (
	"context"
	"log/slog"
	"slices"

	"golang.org/x/sync/errgroup"

	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

// RoutedRepository composes the owner-aware adapters. It holds no request
// identity and opens no SQL roots until an individual operation is called.
type RoutedRepository struct {
	reads       *RoutedReads
	commands    *RoutedCommands
	relations   *RoutedRelations
	social      *RoutedSocial
	activity    *RoutedActivity
	attachments *RoutedAttachments
	uploads     *RoutedUploads
}

func NewRoutedRepository(router *shards.Router, directory access.Directory, keys security.Keyring) (*RoutedRepository, error) {
	reads, err := NewRoutedReads(router)
	if err != nil {
		return nil, err
	}
	authority := access.Service{Directory: directory, Relations: reads}
	commands, err := NewRoutedCommands(router, authority, keys)
	if err != nil {
		return nil, err
	}
	relations, err := NewRoutedRelations(router, authority, keys)
	if err != nil {
		return nil, err
	}
	social, err := NewRoutedSocial(router, authority)
	if err != nil {
		return nil, err
	}
	activity, err := NewRoutedActivity(router, authority)
	if err != nil {
		return nil, err
	}
	attachments, err := NewRoutedAttachments(router)
	if err != nil {
		return nil, err
	}
	uploads, err := NewRoutedUploads(router, directory)
	if err != nil {
		return nil, err
	}
	return &RoutedRepository{
		reads: reads, commands: commands, relations: relations,
		social: social, activity: activity, attachments: attachments, uploads: uploads,
	}, nil
}

// RequestRepository binds the entire public persistence port to one actor and
// one explicit resource owner. A list's candidate set is separate from that
// owner; callers cannot enlarge it by changing a method's actor argument.
type RequestRepository struct {
	root       *RoutedRepository
	snapshot   access.Snapshot
	owner      string
	candidates []string
}

func (r *RoutedRepository) Request(snapshot access.Snapshot, owner string, candidates []string) (*RequestRepository, error) {
	if _, err := requestOwners(snapshot, []string{owner}); err != nil {
		return nil, err
	}
	if candidates == nil {
		candidates = []string{snapshot.Actor}
	}
	if _, err := requestOwners(snapshot, candidates); err != nil {
		return nil, err
	}
	snapshot.Statuses = slices.Clone(snapshot.Statuses)
	snapshot.Profiles = slices.Clone(snapshot.Profiles)
	candidates = slices.Clone(candidates)
	slices.Sort(candidates)
	candidates = slices.Compact(candidates)
	return &RequestRepository{root: r, snapshot: snapshot, owner: owner, candidates: candidates}, nil
}

func (r *RequestRepository) actor(actor string) error {
	if actor != r.snapshot.Actor {
		return fault.New("invalid_request")
	}
	_, err := requestOwners(r.snapshot, []string{actor})
	return err
}

// Run resumes durable user and relationship commands. Each loop owns its leases
// and opens no SQL transaction across an Identity RPC or participant operation.
func (r *RoutedRepository) Run(ctx context.Context, logger *slog.Logger) error {
	group, work := errgroup.WithContext(ctx)
	group.Go(func() error { return r.commands.Run(work, logger) })
	group.Go(func() error { return r.relations.Run(work, logger) })
	return group.Wait()
}
