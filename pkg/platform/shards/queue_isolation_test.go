package shards

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func sharedQueueScanners(t *testing.T) (*QueueScanner, *QueueScanner) {
	t.Helper()
	catalog, err := NewCatalog(testSpec())
	if err != nil {
		t.Fatal(err)
	}
	router := &Router{catalog: catalog, queueScan: &queueAdmission{}}
	first, err := NewQueueScanner(router)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewQueueScanner(router)
	if err != nil {
		t.Fatal(err)
	}
	first.cursor.Store(0)
	second.cursor.Store(0)
	return first, second
}

func TestBlockedPrimaryScanCannotPreventAnotherQueueUsingHealthyPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := sharedQueueScanners(t)
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			defer close(done)
			_, _ = first.Scan(ctx, func(context.Context, BucketWindow) (bool, error) { close(entered); <-release; return false, nil })
		}()
		<-entered
		healthy := false
		found, err := second.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
			healthy = w.ShardID == "discovery-01"
			return healthy, nil
		})
		cancel()
		close(release)
		<-done
		if err != nil || !found || !healthy {
			t.Fatal("one physical scan blocked independent healthy queue", found, healthy, err)
		}
		if _, cached := second.failed.Load("discovery-00"); cached {
			t.Fatal("local lead contention became a failed-primary cache entry")
		}
	})
}

func TestIndependentQueuesHaveAtMostOneLeadPerPhysicalPrimary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := sharedQueueScanners(t)
		var mu sync.Mutex
		active := map[string]int{}
		total, maximum := 0, 0
		var workers sync.WaitGroup
		for _, scanner := range []*QueueScanner{first, second} {
			workers.Go(func() {
				_, err := scanner.Scan(t.Context(), func(_ context.Context, w BucketWindow) (bool, error) {
					mu.Lock()
					active[w.ShardID]++
					total++
					maximum = max(maximum, total)
					if active[w.ShardID] > 1 {
						t.Error("multiple queue leads on one primary")
					}
					mu.Unlock()
					time.Sleep(time.Millisecond)
					mu.Lock()
					active[w.ShardID]--
					total--
					mu.Unlock()
					return false, nil
				})
				if err != nil {
					t.Error(err)
				}
			})
		}
		workers.Wait()
		if maximum != 2 || total != 0 {
			t.Fatal("physical scan slots were not isolated or leaked", maximum, total)
		}
	})
}
