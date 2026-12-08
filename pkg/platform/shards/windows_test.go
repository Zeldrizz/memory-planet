package shards

import "testing"

func TestWindowsInterleavePrimariesAndOwnTheirStorage(t *testing.T) {
	catalog, err := NewCatalog(Spec{Format: 1, MapVersion: 1, Service: "identity", RecoveryEpoch: "4adb570e-7367-4ea6-96d2-8b5a2e3a328d",
		Shards:     []Endpoint{{ID: "first", DSNFile: "first.dsn"}, {ID: "second", DSNFile: "second.dsn"}},
		Placements: []Placement{{First: 0, Last: 2047, ShardID: "first", Generation: 1}, {First: 2048, Last: 4095, ShardID: "second", Generation: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	windows, err := catalog.Windows(64)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int32]bool{}
	for i, window := range windows {
		if len(window.Buckets) == 0 || len(window.Buckets) > 64 || len(window.Buckets) != len(window.Generations) {
			t.Fatal("unbounded window")
		}
		expected := "first"
		if i%2 == 1 {
			expected = "second"
		}
		if window.ShardID != expected {
			t.Fatal("one primary delays another", i, window.ShardID)
		}
		for j, bucket := range window.Buckets {
			route, _ := catalog.Bucket(int(bucket))
			if seen[bucket] || route.ShardID != window.ShardID || route.Generation != window.Generations[j] {
				t.Fatal("missing/repeated/stale window route", bucket)
			}
			seen[bucket] = true
		}
	}
	if len(seen) != BucketCount {
		t.Fatal("incomplete scan")
	}
	windows[0].Buckets[0] = 4000
	fresh, _ := catalog.Windows(64)
	if fresh[0].Buckets[0] != 0 {
		t.Fatal("window modified catalogue storage")
	}
	for _, width := range []int{0, 65} {
		if _, err := catalog.Windows(width); err == nil {
			t.Fatal("unsafe width accepted")
		}
	}
}
