package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

// RoutedCandidates preserves the SQL projection and its epoch checks while
// selecting the primary from the projection owner's bucket. It does not choose
// a database from the requester's identity or scan other shards after a miss.
type RoutedCandidates struct{ router *shards.Router }

func NewRoutedCandidates(router *shards.Router) (*RoutedCandidates, error) {
	if router == nil || router.Catalog() == nil || router.Catalog().Service() != "discovery" {
		return nil, errors.New("Discovery shard router required")
	}
	return &RoutedCandidates{router: router}, nil
}

func (s *RoutedCandidates) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	out := wire.Candidates{Revision: q.Revision, IDs: []string{}}
	if !q.Valid() || q.RecoveryEpoch != s.router.Catalog().Epoch() {
		return out, fault.New("validation_failed")
	}
	err := s.router.WithOwner(ctx, q.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		store := Store{Pool: tx, Epoch: s.router.Catalog().Epoch()}
		var err error
		out, err = store.Candidates(ctx, q)
		return err
	})
	if errors.Is(err, shards.ErrBusy) || errors.Is(err, shards.ErrRouteUnavailable) {
		return out, fault.Wrap("dependency_unavailable", err)
	}
	return out, Translate(err)
}
