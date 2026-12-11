package shards

import "errors"

// BucketWindow owns its slice storage. Callers may keep independent cursors for
// different job queues without exposing or mutating the catalogue's routes.
type BucketWindow struct {
	ShardID     string
	Buckets     []int32
	Generations []int64
}

func (c *Catalog) Windows(width int) ([]BucketWindow, error) {
	if c == nil || width < 1 || width > 64 {
		return nil, errors.New("bucket window must contain 1..64 routes")
	}
	perShard := [][]BucketWindow{}
	longest := 0
	for _, endpoint := range c.Endpoints() {
		group := []BucketWindow{}
		window := BucketWindow{ShardID: endpoint.ID}
		for _, route := range c.routes {
			if route.ShardID != endpoint.ID {
				continue
			}
			window.Buckets = append(window.Buckets, int32(route.Bucket))
			window.Generations = append(window.Generations, route.Generation)
			if len(window.Buckets) == width {
				group = append(group, window)
				window = BucketWindow{ShardID: endpoint.ID}
			}
		}
		if len(window.Buckets) > 0 {
			group = append(group, window)
		}
		perShard = append(perShard, group)
		longest = max(longest, len(group))
	}
	// Interleave physical primaries. A long run of timed-out windows from one
	// unavailable shard must not precede all work of the healthy shards.
	windows := []BucketWindow{}
	for round := range longest {
		for _, group := range perShard {
			if round < len(group) {
				windows = append(windows, group[round])
			}
		}
	}
	return windows, nil
}
