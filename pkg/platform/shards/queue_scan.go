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
	slots   *queueAdmission
}

func NewQueueScanner(router *Router) (*QueueScanner, error) {
	if router == nil || router.Catalog() == nil || router.queueScan == nil {
		return nil, errors.New("queue shard catalogue required")
	}
	windows, err := router.Catalog().Windows(64)
	if err != nil || len(windows) == 0 {
		return nil, errors.New("queue bucket windows required")
	}
	s := &QueueScanner{
		windows: windows,
		failed:  &router.queueFailures,
		gate:    make(chan struct{}, 1),
		slots:   router.queueScan,
	}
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
	// One round per queue protects its cursor. Other queues do not wait for
	// this whole round: each primary has a separate short SQL lead slot.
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
		found, err := s.visit(ctx, window, visit)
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

// A slow scan on one primary must not keep an unrelated primary idle. Slots
// are shared across queues and bounded to one technical lead per primary;
// the ordinary router still enforces the process and pool admission limits.
type queueAdmission struct{ slots sync.Map }

func (a *queueAdmission) acquire(ctx context.Context, id string) (func(), error) {
	saved, _ := a.slots.LoadOrStore(id, make(chan struct{}, 1))
	slot := saved.(chan struct{})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	}
}

func (s *QueueScanner) visit(ctx context.Context, w BucketWindow, visit func(context.Context, BucketWindow) (bool, error)) (bool, error) {
	lead, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	defer stop()
	release, err := s.slots.acquire(lead, w.ShardID)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// Waiting behind another local scan says nothing about the primary's
		// availability and must not enter the shared failure cache.
		return false, ErrBusy
	}
	defer release()
	return visit(lead, w)
}
