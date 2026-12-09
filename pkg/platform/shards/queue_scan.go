package shards

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

type scanFailure struct {
	until time.Time
	err   error
}

// QueueScanner visits interleaved technical queue windows, never private data
// by an unverified resource ID. Each call owns a complete round: concurrent
// callers cannot advance a shared cursor past one another's unseen windows.
type QueueScanner struct {
	windows []BucketWindow
	cursor  atomic.Uint64
	failed  *sync.Map
	gate    chan struct{}
}

func NewQueueScanner(router *Router) (*QueueScanner, error) {
	if router == nil || router.Catalog() == nil || router.queueScan == nil {
		return nil, errors.New("queue shard catalogue required")
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil || len(windows) == 0 {
		return nil, errors.New("queue bucket windows required")
	}
	s := &QueueScanner{windows: windows, failed: &router.queueFailures, gate: router.queueScan}
	s.cursor.Store(rand.Uint64N(uint64(len(windows))))
	return s, nil
}

// Scan stops at the first lead and closes the lead transaction before returning.
// Empty windows do not incur a polling delay. A failed primary is tried once
// per round and backed off for one second across all queues of this router; that scheduling hint
// grants no lease or authorization. An incomplete empty round remains an error.
func (s *QueueScanner) Scan(ctx context.Context, visit func(context.Context, BucketWindow) (bool, error)) (bool, error) {
	if visit == nil {
		return false, errors.New("queue visitor required")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// Technical queue rounds share one slot per router. Their short SQL leads
	// must not saturate a small runtime pool or starve acknowledgement writes.
	// This slot is released before any caller executes a job or contacts a peer.
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case s.gate <- struct{}{}:
	}
	defer func() { <-s.gate }()
	start := int((s.cursor.Add(1) - 1) % uint64(len(s.windows)))
	skipped := map[string]bool{}
	var unavailable error
	for offset := range s.windows {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		window := s.windows[(start+offset)%len(s.windows)]
		// A bounded round may exhaust its deadline. Resume after its last
		// visited window instead of repeatedly scanning the same prefix.
		s.cursor.Store(uint64((start + offset + 1) % len(s.windows)))
		if skipped[window.ShardID] {
			continue
		}
		saved, _ := s.failed.Load(window.ShardID)
		failure, _ := saved.(scanFailure)
		if time.Now().Before(failure.until) {
			skipped[window.ShardID] = true
			if unavailable == nil {
				unavailable = failure.err
			}
			continue
		}
		lead, stop := context.WithTimeout(ctx, 200*time.Millisecond)
		found, err := visit(lead, window)
		stop()
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err != nil {
			skipped[window.ShardID] = true
			// Local admission pressure is not a failed primary. Availability
			// backoff is shared across queues using the same physical pools.
			if !errors.Is(err, ErrBusy) {
				s.failed.Store(window.ShardID, scanFailure{until: time.Now().Add(time.Second), err: err})
			}
			if unavailable == nil {
				unavailable = err
			}
			continue
		}
		if found {
			return true, nil
		}
	}
	return false, unavailable
}
