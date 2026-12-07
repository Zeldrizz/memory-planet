package candidatecache

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/fault"
)

const cacheTimeout = 20 * time.Millisecond
const cacheTTL = 30 * time.Second

// The index RPC has a 250 ms budget: cache20 + source150 + write20,
// leaving 60 ms for validation, serialization and transport.
const loadTimeout = 190 * time.Millisecond
const sourceTimeout = 150 * time.Millisecond
const concurrentLoads = 32

type Source interface {
	Candidates(context.Context, wire.CandidateQuery) (wire.Candidates, error)
}
type Storage interface {
	Read(context.Context, string) ([]byte, error)
	Write(context.Context, string, []byte, time.Duration) error
}

type Service struct {
	source  Source
	cache   Storage
	secret  []byte
	metrics *metrics
	flights singleflight.Group
	slots   chan struct{}
	circuit breaker
	now     func() time.Time
}

func New(source Source, cache Storage, secret []byte, reg prometheus.Registerer) (*Service, error) {
	if source == nil || cache == nil || len(secret) != 32 {
		return nil, errors.New("complete candidate cache dependencies required")
	}
	return &Service{
		source:  source,
		cache:   cache,
		secret:  append([]byte(nil), secret...),
		metrics: newMetrics(reg),
		slots:   make(chan struct{}, concurrentLoads),
		now:     time.Now,
	}, nil
}

func (s *Service) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	if err := ctx.Err(); err != nil {
		return wire.Candidates{}, err
	}
	key, err := cacheKey(q)
	if err != nil {
		return wire.Candidates{}, fault.New("invalid_request")
	}
	// The shared source read has its own short deadline. One disconnecting
	// caller cannot cancel the work still awaited by another request.
	result := s.flights.DoChan(key, func() (any, error) {
		deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), loadTimeout)
		defer cancel()
		if value, hit := s.read(deadline, key, q); hit {
			return value, nil
		}
		return s.load(deadline, key, q)
	})
	s.metrics.waiters.Inc()
	defer s.metrics.waiters.Dec()
	select {
	case <-ctx.Done():
		return wire.Candidates{}, ctx.Err()
	case value := <-result:
		if value.Err != nil {
			return wire.Candidates{}, value.Err
		}
		if value.Shared {
			s.metrics.shared.Inc()
		}
		return clone(value.Val.(wire.Candidates)), nil
	}
}

func (s *Service) read(ctx context.Context, key string, q wire.CandidateQuery) (wire.Candidates, bool) {
	ticket, allowed := s.circuit.allow(s.now())
	if !allowed {
		s.metrics.reads.WithLabelValues("bypass").Inc()
		return wire.Candidates{}, false
	}
	deadline, cancel := context.WithTimeout(ctx, cacheTimeout)
	raw, err := s.cache.Read(deadline, key)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			s.circuit.finish(ticket, s.now(), false)
		} else {
			s.circuit.abandon(ticket)
		}
		s.metrics.reads.WithLabelValues("unavailable").Inc()
		return wire.Candidates{}, false
	}
	s.circuit.finish(ticket, s.now(), true)
	if len(raw) == 0 {
		s.metrics.reads.WithLabelValues("miss").Inc()
		return wire.Candidates{}, false
	}
	value, valid := unseal(s.secret, key, raw, q)
	if !valid {
		s.metrics.reads.WithLabelValues("invalid").Inc()
		return wire.Candidates{}, false
	}
	s.metrics.reads.WithLabelValues("hit").Inc()
	return value, true
}

func (s *Service) load(ctx context.Context, key string, q wire.CandidateQuery) (wire.Candidates, error) {
	select {
	case s.slots <- struct{}{}:
	default:
		s.metrics.loads.WithLabelValues("saturated").Inc()
		return wire.Candidates{}, fault.New("dependency_unavailable")
	}
	s.metrics.active.Inc()
	defer func() { <-s.slots; s.metrics.active.Dec() }()
	deadline, stop := context.WithTimeout(ctx, sourceTimeout)
	value, err := s.source.Candidates(deadline, q)
	stop()
	if err != nil {
		s.metrics.loads.WithLabelValues("error").Inc()
		return wire.Candidates{}, err
	}
	if value.Revision != q.Revision || len(value.IDs) > wire.CandidateLimit || (value.Complete && !value.ValidFor(q.Revision)) {
		s.metrics.loads.WithLabelValues("error").Inc()
		return wire.Candidates{}, fault.New("dependency_unavailable")
	}
	s.metrics.loads.WithLabelValues("success").Inc()
	value = clone(value)
	if !value.Complete {
		s.metrics.writes.WithLabelValues("ineligible").Inc()
		return value, nil
	}
	raw, err := seal(s.secret, key, value)
	if err != nil {
		s.metrics.writes.WithLabelValues("ineligible").Inc()
		return value, nil
	}
	s.write(ctx, key, raw)
	return value, nil
}

func (s *Service) write(ctx context.Context, key string, raw []byte) {
	ticket, allowed := s.circuit.allow(s.now())
	if !allowed {
		s.metrics.writes.WithLabelValues("bypass").Inc()
		return
	}
	deadline, cancel := context.WithTimeout(ctx, cacheTimeout)
	err := s.cache.Write(deadline, key, raw, cacheTTL)
	cancel()
	if ctx.Err() == nil {
		s.circuit.finish(ticket, s.now(), err == nil)
	} else {
		s.circuit.abandon(ticket)
	}
	outcome := "stored"
	if err != nil {
		outcome = "unavailable"
	}
	s.metrics.writes.WithLabelValues(outcome).Inc()
}
