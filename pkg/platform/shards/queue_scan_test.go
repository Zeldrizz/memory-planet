package shards

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func queueScanner(t *testing.T) *QueueScanner {
	t.Helper()
	catalog, err := NewCatalog(testSpec())
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewQueueScanner(&Router{catalog: catalog, queueScan: make(chan struct{}, 1)})
	if err != nil {
		t.Fatal(err)
	}
	s.cursor.Store(0)
	return s
}

func TestQueueScanOwnsCompleteConcurrentRounds(t *testing.T) {
	s := queueScanner(t)
	var workers sync.WaitGroup
	for range 12 {
		workers.Go(func() {
			seen := map[int32]bool{}
			found, err := s.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
				for _, bucket := range w.Buckets {
					if seen[bucket] {
						t.Errorf("bucket visited twice: %d", bucket)
					}
					seen[bucket] = true
				}
				return false, nil
			})
			if err != nil || found || len(seen) != BucketCount {
				t.Errorf("incomplete round: buckets=%d found=%v err=%v", len(seen), found, err)
			}
		})
	}
	workers.Wait()
}

func TestQueueScanIsolatesFailureAndBacksOffWithoutLosingHealthyWork(t *testing.T) {
	s := queueScanner(t)
	unavailable := errors.New("fixture primary unavailable")
	calls := map[string]int{}
	visit := func(_ context.Context, w BucketWindow) (bool, error) {
		calls[w.ShardID]++
		if w.ShardID == "discovery-00" {
			return false, unavailable
		}
		return w.Buckets[len(w.Buckets)-1] == BucketCount-1, nil
	}
	for round := range 2 {
		found, err := s.Scan(t.Context(), visit)
		if err != nil || !found || calls["discovery-00"] != 1 {
			t.Fatal("healthy tail work blocked by failed primary", round, calls, found, err)
		}
	}
	if calls["discovery-01"] != 64 {
		t.Fatal("healthy windows skipped", calls)
	}
	// Expire scheduling backoff without sleeping; the primary must be probed
	// again rather than excluded from future rounds permanently.
	s.failed.Store("discovery-00", scanFailure{until: time.Now().Add(-time.Second), err: unavailable})
	_, _ = s.Scan(t.Context(), visit)
	if calls["discovery-00"] != 2 {
		t.Fatal("failed primary never re-probed", calls)
	}
}

func TestQueueScanDoesNotReportIncompleteRoundAsEmpty(t *testing.T) {
	s := queueScanner(t)
	unavailable := errors.New("fixture unavailable")
	for range 2 {
		found, err := s.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
			if w.ShardID == "discovery-00" {
				return false, unavailable
			}
			return false, nil
		})
		if found || !errors.Is(err, unavailable) {
			t.Fatal("incomplete queue reported empty", found, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	found, err := s.Scan(ctx, func(context.Context, BucketWindow) (bool, error) {
		t.Error("canceled scan reached database visitor")
		return true, nil
	})
	if found || !errors.Is(err, context.Canceled) {
		t.Fatal(found, err)
	}
}

func TestQueueScanChecksCancellationAfterVisitor(t *testing.T) {
	s := queueScanner(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	found, err := s.Scan(ctx, func(context.Context, BucketWindow) (bool, error) {
		cancel()
		return true, nil
	})
	if found || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled lead escaped", found, err)
	}
}

func TestQueueScanRetainsProgressAfterInterruptedRound(t *testing.T) {
	s := queueScanner(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	visited := 0
	_, err := s.Scan(ctx, func(context.Context, BucketWindow) (bool, error) {
		visited++
		if visited == 3 {
			cancel()
		}
		return false, nil
	})
	if !errors.Is(err, context.Canceled) || visited != 3 {
		t.Fatal(visited, err)
	}
	var first int32
	found, err := s.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
		first = w.Buckets[0]
		return true, nil
	})
	if err != nil || !found || first != s.windows[3].Buckets[0] {
		t.Fatal("interrupted scan restarted from old prefix", first, err)
	}
}

func TestQueueScanSharesPhysicalPrimaryBackoffAcrossIndependentQueues(t *testing.T) {
	catalog, err := NewCatalog(testSpec())
	if err != nil {
		t.Fatal(err)
	}
	router := &Router{catalog: catalog, queueScan: make(chan struct{}, 1)}
	failedCalls := 0
	for range 4 {
		scanner, err := NewQueueScanner(router)
		if err != nil {
			t.Fatal(err)
		}
		scanner.cursor.Store(0)
		found, err := scanner.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
			if w.ShardID == "discovery-00" {
				failedCalls++
				return false, ErrRouteUnavailable
			}
			return true, nil
		})
		if err != nil || !found {
			t.Fatal("healthy queue blocked by unrelated primary", found, err)
		}
	}
	if failedCalls != 1 {
		t.Fatal("independent queues repeatedly probed the same failed primary", failedCalls)
	}
}

func TestQueueScanDoesNotCacheLocalAdmissionAsPhysicalPrimaryFailure(t *testing.T) {
	scanner := queueScanner(t)
	found, err := scanner.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
		if w.ShardID == "discovery-00" {
			return false, ErrBusy
		}
		return false, nil
	})
	if found || !errors.Is(err, ErrBusy) {
		t.Fatal(found, err)
	}
	scanner.cursor.Store(0)
	found, err = scanner.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
		return w.ShardID == "discovery-00", nil
	})
	if err != nil || !found {
		t.Fatal("local contention hid an otherwise healthy primary", found, err)
	}
}
