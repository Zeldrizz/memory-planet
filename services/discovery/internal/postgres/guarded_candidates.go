package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

type CandidateReader interface {
	Candidates(context.Context, wire.CandidateQuery) (wire.Candidates, error)
}

type GuardedCandidates struct {
	router *shards.Router
	source CandidateReader
}

func NewGuardedCandidates(router *shards.Router, source CandidateReader) (*GuardedCandidates, error) {
	if _, err := NewRoutedCandidates(router); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, fault.New("dependency_unavailable")
	}
	return &GuardedCandidates{router: router, source: source}, nil
}

func (s *GuardedCandidates) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	if !q.Valid() || q.RecoveryEpoch != s.router.Catalog().Epoch() {
		return wire.Candidates{}, fault.New("invalid_request")
	}
	deadline, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	out, err := s.source.Candidates(deadline, q)
	if err != nil {
		return wire.Candidates{}, err
	}
	// Validate the route AFTER waiting for the shared cache load. No connection
	// is held while another goroutine needs the same pool, and a caller joining
	// an older completed flight cannot reuse a proof after its bucket was fenced.
	fence, stop := context.WithTimeout(deadline, 40*time.Millisecond)
	err = s.router.WithOwner(fence, q.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var current bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.owner_segments WHERE owner_id=$1
          AND generation=$2 AND revision=$3 AND desired_revision<=$3 AND NOT tombstoned AND current_build IS NOT NULL)`,
			q.OwnerID, q.Generation, q.Revision.Revision).Scan(&current); err != nil {
			return err
		}
		if !current {
			out.Complete = false
			out.IDs = []string{}
		}
		return nil
	})
	stop()
	if err != nil {
		return wire.Candidates{}, routeError(err)
	}
	return out, nil
}
