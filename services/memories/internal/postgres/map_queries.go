package postgres

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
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

// Facet rows use the authorized relation on every page. Neither a name nor a
// continuation can reveal a private record; the key is independent of labels.
func (s *Store) MemoryFilters(ctx context.Context, actor string, q paging.Query) ([]memory.Facet, error) {
	rows, err := s.Pool.Query(ctx, `
	WITH
	    visible AS MATERIALIZED (
	        SELECT m.id,
	            m.owner_id,
	            m.access_category_id, m.state
	        FROM app.memories m
	        WHERE m.created_at <= $3
	            AND app.can_view_memory ($1, m)
	    ),
	    facets AS (
	        SELECT DISTINCT
	            'authors' AS kind,
	            u.id,
	            u.display_name AS name,
	            '' AS owner_id
	        FROM visible v
	            JOIN app.subjects u ON u.id = v.owner_id
	        UNION ALL
	        SELECT DISTINCT
	            'categories', c.id,
	            c.name,
	            c.owner_id::text
	        FROM visible v
	            JOIN app.access_categories c ON c.id = v.access_category_id
	            AND c.created_at <= $3
	        UNION ALL
	        SELECT DISTINCT
	            'tags', t.id,
	            t.name,
	            t.owner_id::text
	        FROM visible v
	            JOIN app.memory_tags mt ON mt.memory_id = v.id
	            JOIN app.tags t ON t.id = mt.tag_id
	            AND t.created_at <= $3
	        UNION ALL
	        SELECT DISTINCT
	            'collections', c.id,
	            c.title,
	            c.owner_id::text
	        FROM visible v
	            JOIN app.collection_memories cm ON cm.memory_id = v.id
	            JOIN app.collections c ON c.id = cm.collection_id
                AND app.can_view_collection($1,c,v.state)
	            AND c.created_at <= $3
	    )
	SELECT kind,
	    id::text,
	    name,
	    owner_id
	FROM facets
	WHERE (kind || ':' || id::text) COLLATE "C" > $2 COLLATE "C"
	ORDER BY (kind || ':' || id::text) COLLATE "C"
	LIMIT $4
	`, actor, q.After, q.Cutoff, q.Limit+1)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	out := []memory.Facet{}
	for rows.Next() {
		var f memory.Facet
		if err = rows.Scan(&f.Kind, &f.ID, &f.Name, &f.OwnerID); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, Translate(rows.Err())
}
