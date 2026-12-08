package postgres

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

const clusterCursorPrefix = "cluster-v2:"

type clusterScope struct {
	Filter   memory.Filter   `json:"filter"`
	Viewport memory.Bounds   `json:"viewport"`
	Cell     memory.GridCell `json:"cell"`
}

func (s *Store) ExpandCluster(ctx context.Context, actor, token, cursor string, limit int, keys security.Keyring) (memory.Page, error) {
	filter, err := decodeClusterFilter(actor, token, keys)
	if err != nil {
		return memory.Page{}, err
	}
	return s.ListMemories(ctx, actor, filter, limit, cursor, keys)
}

func decodeClusterFilter(actor, token string, keys security.Keyring) (memory.Filter, error) {
	signed, err := keys.DecodeScopedCursor(token, actor, clusterCursorPrefix, time.Now())
	if err != nil {
		return memory.Filter{}, fault.New("invalid_cursor")
	}
	var scope clusterScope
	if err = json.Unmarshal([]byte(strings.TrimPrefix(signed.Filter, clusterCursorPrefix)), &scope); err != nil || !scope.Viewport.Valid() || !scope.Cell.Valid() {
		return memory.Filter{}, fault.New("invalid_cursor")
	}
	scope.Filter.Bounds = &scope.Viewport
	scope.Filter.ClusterCell = &scope.Cell
	scope.Filter.PublishedOnly = true
	return scope.Filter, nil
}
