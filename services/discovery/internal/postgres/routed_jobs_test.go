package postgres

import (
	"sync/atomic"
	"testing"

	"memoryplanet/platform/shards"
)

func TestSchedulerVisitsEveryBucketInBoundedWindows(t *testing.T) {
	catalog, err := shards.NewCatalog(shards.Spec{Format: 1, MapVersion: 1, Service: "discovery", RecoveryEpoch: "4adb570e-7367-4ea6-96d2-8b5a2e3a328d",
		Shards:     []shards.Endpoint{{ID: "first", DSNFile: "first.dsn"}, {ID: "second", DSNFile: "second.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 1700, ShardID: "first", Generation: 1}, {First: 1701, Last: 4095, ShardID: "second", Generation: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	scheduler := newRoutedScheduler(catalog)
	seen := map[int32]bool{}
	var cursor atomic.Uint64
	for range len(scheduler.windows) {
		window := scheduler.next(&cursor)
		if len(window.buckets) == 0 || len(window.buckets) > 64 || len(window.generations) != len(window.buckets) {
			t.Fatal("unbounded scheduler window")
		}
		for i, bucket := range window.buckets {
			route, _ := catalog.Bucket(int(bucket))
			if seen[bucket] || route.ShardID != window.shard || route.Generation != window.generations[i] {
				t.Fatal("wrong route or repeated bucket", bucket)
			}
			seen[bucket] = true
		}
	}
	if len(seen) != shards.BucketCount {
		t.Fatal("scheduler starves some buckets", len(seen))
	}
	if got := scheduler.next(&cursor); got.shard != scheduler.windows[0].shard || got.buckets[0] != scheduler.windows[0].buckets[0] {
		t.Fatal("scheduler did not wrap")
	}
}
