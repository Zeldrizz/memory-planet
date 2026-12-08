package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"regexp"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/discovery/internal/geodata"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/shards"
)

type RoutedRepository struct {
	router     *shards.Router
	candidates *RoutedCandidates
	catalogSHA string
	scheduler  *routedScheduler
}

// Every physical shard contains the same public city catalogue. Its expected
// digest is deployment configuration, never a value supplied by an HTTP client.
func NewRoutedRepository(router *shards.Router, catalogSHA string) (*RoutedRepository, error) {
	source, err := NewRoutedCandidates(router)
	if err != nil {
		return nil, err
	}
	if !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(catalogSHA) {
		return nil, errors.New("expected city catalogue digest required")
	}
	return &RoutedRepository{router: router, candidates: source, catalogSHA: catalogSHA, scheduler: newRoutedScheduler(router.Catalog())}, nil
}

func (s *RoutedRepository) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	return s.candidates.Candidates(ctx, q)
}

func (s *RoutedRepository) DeleteAccount(ctx context.Context, command identity.DeleteCommand) (identity.DeleteReceipt, error) {
	var out identity.DeleteReceipt
	err := s.router.WithOwner(ctx, command.OwnerID, func(ctx context.Context, tx pgx.Tx, _ shards.Route) error {
		var err error
		out, err = (&Store{Pool: tx, Epoch: s.router.Catalog().Epoch()}).DeleteAccount(ctx, command)
		return err
	})
	return out, routeError(err)
}

func (s *RoutedRepository) catalogue(ctx context.Context, tx pgx.Tx) error {
	var ready bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM geodata.catalog_version WHERE singleton AND sha256=$1 AND city_count>0)`, s.catalogSHA).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return fault.New("dependency_unavailable")
	}
	return nil
}

func (s *RoutedRepository) SearchCities(ctx context.Context, query string) ([]geodata.Place, error) {
	normalized, err := normalizedCityQuery(query)
	if err != nil {
		return nil, err
	}
	endpoints := s.router.Catalog().Endpoints()
	hash := sha256.Sum256([]byte(normalized))
	start := int(binary.BigEndian.Uint32(hash[:4]) % uint32(len(endpoints)))
	var last error
	for offset := range len(endpoints) {
		var out []geodata.Place
		attempt, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		err := s.router.WithShard(attempt, endpoints[(start+offset)%len(endpoints)].ID, func(ctx context.Context, tx pgx.Tx) error {
			if err := s.catalogue(ctx, tx); err != nil {
				return err
			}
			var err error
			out, err = (&Store{Pool: tx, Epoch: s.router.Catalog().Epoch()}).SearchCities(ctx, query)
			return err
		})
		cancel()
		if err == nil {
			return out, nil
		}
		if fault.Code(err) == "validation_failed" || fault.Code(err) == "invalid_request" {
			return nil, err
		}
		last = err
		if ctx.Err() != nil {
			break
		}
	}
	return nil, fault.Wrap("dependency_unavailable", last)
}

// A healthy subset remains routable during a shard outage. Probe each primary
// with bounded concurrency; no owner data is read, and a single healthy replica
// of the configured public catalogue is sufficient to admit this API process.
func (s *RoutedRepository) Ready(ctx context.Context) error {
	if err := s.router.CheckOpen(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	endpoints := s.router.Catalog().Endpoints()
	jobs := make(chan string, len(endpoints))
	for _, endpoint := range endpoints {
		jobs <- endpoint.ID
	}
	close(jobs)
	available := make(chan struct{}, 1)
	var group sync.WaitGroup
	for range min(32, len(endpoints)) {
		group.Go(func() {
			for id := range jobs {
				if ctx.Err() != nil {
					return
				}
				err := s.router.WithShard(ctx, id, s.catalogue)
				if err == nil {
					select {
					case available <- struct{}{}:
					default:
					}
					cancel()
					return
				}
			}
		})
	}
	group.Wait()
	select {
	case <-available:
		return nil
	default:
		return fault.New("dependency_unavailable")
	}
}

func routeError(err error) error {
	if errors.Is(err, shards.ErrBusy) || errors.Is(err, shards.ErrRouteUnavailable) {
		return fault.Wrap("dependency_unavailable", err)
	}
	return Translate(err)
}
