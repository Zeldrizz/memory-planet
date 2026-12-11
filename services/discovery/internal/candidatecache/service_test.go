package candidatecache

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/platform/fault"
)

type sourceFunc func(context.Context, wire.CandidateQuery) (wire.Candidates, error)

func (f sourceFunc) Candidates(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
	return f(ctx, q)
}

type memoryStorage struct {
	mu                    sync.Mutex
	values                map[string][]byte
	reads, writes         int
	ttl                   time.Duration
	readError, writeError error
	readHook              func(context.Context) error
}

func (c *memoryStorage) Read(ctx context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	c.reads++
	hook, err := c.readHook, c.readError
	raw := append([]byte(nil), c.values[key]...)
	c.mu.Unlock()
	if hook != nil {
		err = hook(ctx)
	}
	return raw, err
}
func (c *memoryStorage) Write(_ context.Context, key string, raw []byte, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes++
	c.ttl = ttl
	if c.writeError != nil {
		return c.writeError
	}
	c.values[key] = append([]byte(nil), raw...)
	return nil
}
func query() wire.CandidateQuery {
	return wire.CandidateQuery{Revision: wire.Revision{OwnerID: uuid.NewString(), Generation: 1, Revision: 2, RecoveryEpoch: uuid.NewString()}, Bounds: wire.Bounds{West: 69, East: 70, South: 41, North: 42}}
}
func result(q wire.CandidateQuery) wire.Candidates {
	return wire.Candidates{Revision: q.Revision, Complete: true, IDs: []string{uuid.NewString()}}
}
func newService(t *testing.T, source Source, cache Storage) *Service {
	t.Helper()
	s, err := New(source, cache, []byte(strings.Repeat("k", 32)), nil)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func storage() *memoryStorage { return &memoryStorage{values: map[string][]byte{}} }

func TestCacheKeyBindsEveryRevisionAxisAndExactBounds(t *testing.T) {
	q := query()
	key, err := cacheKey(q)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*wire.CandidateQuery){
		func(q *wire.CandidateQuery) { q.OwnerID = uuid.NewString() },
		func(q *wire.CandidateQuery) { q.Generation++ }, func(q *wire.CandidateQuery) { q.Revision.Revision++ },
		func(q *wire.CandidateQuery) { q.RecoveryEpoch = uuid.NewString() },
		func(q *wire.CandidateQuery) { q.Bounds.West = math.Nextafter(q.Bounds.West, 70) },
		func(q *wire.CandidateQuery) { q.Bounds.East = math.Nextafter(q.Bounds.East, 71) },
		func(q *wire.CandidateQuery) { q.Bounds.South = 40 }, func(q *wire.CandidateQuery) { q.Bounds.North = 43 },
	} {
		other := q
		change(&other)
		got, err := cacheKey(other)
		if err != nil || got == key {
			t.Fatal("cache scope collided", err)
		}
	}
	q.Bounds.West = 0
	a, _ := cacheKey(q)
	q.Bounds.West = math.Copysign(0, -1)
	b, _ := cacheKey(q)
	if a != b {
		t.Fatal("negative zero was not normalized")
	}
	q.Tombstoned = true
	if _, err = cacheKey(q); err == nil {
		t.Fatal("tombstoned query cached")
	}
}

func TestWarmCacheAvoidsSourceAndDoesNotShareMutableSlices(t *testing.T) {
	q := query()
	value := result(q)
	cache := storage()
	var calls atomic.Int64
	s := newService(t, sourceFunc(func(context.Context, wire.CandidateQuery) (wire.Candidates, error) { calls.Add(1); return value, nil }), cache)
	for range 5 {
		out, err := s.Candidates(context.Background(), q)
		if err != nil || out.IDs[0] != value.IDs[0] {
			t.Fatal(out, err)
		}
		out.IDs[0] = "changed caller slice"
	}
	if calls.Load() != 1 || cache.writes != 1 || cache.ttl != 30*time.Second {
		t.Fatal("cache-aside or TTL failed", calls.Load(), cache.writes, cache.ttl)
	}
	if testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit")) != 4 || testutil.ToFloat64(s.metrics.reads.WithLabelValues("miss")) != 1 {
		t.Fatal("hit metrics incorrect")
	}
}

func TestIncompleteAndCorruptProofsDoNotEnterCache(t *testing.T) {
	q := query()
	cache := storage()
	value := result(q)
	value.Complete = false
	s := newService(t, sourceFunc(func(context.Context, wire.CandidateQuery) (wire.Candidates, error) { return value, nil }), cache)
	for range 2 {
		out, err := s.Candidates(context.Background(), q)
		if err != nil || out.Complete {
			t.Fatal(out, err)
		}
	}
	if cache.writes != 0 {
		t.Fatal("partial result cached")
	}
	value.Complete = true
	value.IDs = append(value.IDs, value.IDs[0])
	if _, err := s.Candidates(context.Background(), q); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("duplicate source IDs accepted", err)
	}
	cache.readError = errors.New("offline")
	value.IDs = value.IDs[:1]
	if _, err := s.Candidates(context.Background(), q); err != nil {
		t.Fatal("Redis outage blocked source", err)
	}
	if cache.writes != 0 {
		t.Fatal("open cache circuit still wrote")
	}
}

func TestCoalescedReadSurvivesFirstCallerCancellation(t *testing.T) {
	q := query()
	value := result(q)
	cache := storage()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	s := newService(t, sourceFunc(func(ctx context.Context, _ wire.CandidateQuery) (wire.Candidates, error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-release:
			return value, nil
		case <-ctx.Done():
			return wire.Candidates{}, ctx.Err()
		}
	}), cache)
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { _, err := s.Candidates(ctx, q); first <- err }()
	<-entered
	next := make(chan error, 1)
	go func() { _, err := s.Candidates(context.Background(), q); next <- err }()
	deadline := time.Now().Add(time.Second)
	for testutil.ToFloat64(s.metrics.waiters) < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if testutil.ToFloat64(s.metrics.waiters) < 2 {
		t.Fatal("second caller never joined")
	}
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled caller did not exit", err)
	}
	close(release)
	if err := <-next; err != nil {
		t.Fatal("shared read cancelled by first caller", err)
	}
	if calls.Load() != 1 {
		t.Fatal("source request was duplicated")
	}
	if testutil.ToFloat64(s.metrics.shared) < 1 {
		t.Fatal("coalescing not observed")
	}
}

func TestDistinctLoadsAreBoundedAndDrain(t *testing.T) {
	cache := storage()
	release := make(chan struct{})
	done := make(chan error, concurrentLoads)
	s := newService(t, sourceFunc(func(ctx context.Context, q wire.CandidateQuery) (wire.Candidates, error) {
		select {
		case <-release:
			return result(q), nil
		case <-ctx.Done():
			return wire.Candidates{}, ctx.Err()
		}
	}), cache)
	for range concurrentLoads {
		q := query()
		go func() { _, err := s.Candidates(context.Background(), q); done <- err }()
	}
	deadline := time.Now().Add(150 * time.Millisecond)
	for testutil.ToFloat64(s.metrics.active) < concurrentLoads && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if testutil.ToFloat64(s.metrics.active) != concurrentLoads {
		close(release)
		t.Fatal("load fixture did not fill")
	}
	if _, err := s.Candidates(context.Background(), query()); fault.Code(err) != "dependency_unavailable" {
		t.Fatal("load bulkhead was exceeded", err)
	}
	close(release)
	for range concurrentLoads {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if testutil.ToFloat64(s.metrics.active) != 0 {
		t.Fatal("source slots leaked")
	}
}

func TestCacheTimeoutOpensCircuitAndCancelledProbeCanRetry(t *testing.T) {
	q := query()
	cache := storage()
	var times atomic.Int64
	cache.readHook = func(ctx context.Context) error { times.Add(1); <-ctx.Done(); return ctx.Err() }
	s := newService(t, sourceFunc(func(context.Context, wire.CandidateQuery) (wire.Candidates, error) { return result(q), nil }), cache)
	clock := time.Now()
	s.now = func() time.Time { return clock }
	if _, err := s.Candidates(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Candidates(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if times.Load() != 1 {
		t.Fatal("open circuit hammered Redis")
	}
	clock = clock.Add(openInterval)
	cache.readHook = nil
	cache.readError = nil
	if _, err := s.Candidates(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if cache.writes != 1 {
		t.Fatal("half-open probe did not restore cache writes")
	}
	if _, err := s.Candidates(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(s.metrics.reads.WithLabelValues("hit")) != 1 {
		t.Fatal("cache did not recover")
	}
}
