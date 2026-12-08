package postgres

import (
	"context"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
)

// Facet rows use the authorized relation on every page. Neither a name nor a
// continuation can reveal a private record; the key is independent of labels.
func (s *Store) MemoryFilters(ctx context.Context, actor string, q paging.Query) ([]memory.Facet, error) {
	return s.memoryFilterRows(ctx, actor, nil, q)
}

func (s *Store) memoryFilterRows(ctx context.Context, actor string, owners []string, q paging.Query) ([]memory.Facet, error) {
	rows, err := s.Pool.Query(ctx, `
WITH visible AS MATERIALIZED (
    SELECT m.id, m.owner_id, m.access_category_id, m.state
    FROM app.memories m
    WHERE m.created_at <= $3
        AND app.can_view_memory($1, m)
        AND ($5::uuid[] IS NULL OR m.owner_id = ANY($5))
), integrity AS MATERIALIZED (
    SELECT $5::uuid[] IS NULL OR NOT EXISTS (
        SELECT 1
        FROM visible v
        JOIN app.collection_memories cm ON cm.memory_id = v.id
        JOIN app.collections c ON c.id = cm.collection_id
        WHERE cm.owner_id <> v.owner_id OR c.owner_id <> v.owner_id
    ) AS valid
), facets AS (
    SELECT DISTINCT 'authors' AS kind, u.id, u.display_name AS name, '' AS owner_id
    FROM visible v
    JOIN app.subjects u ON u.id = v.owner_id

    UNION ALL

    SELECT DISTINCT 'categories', c.id, c.name, c.owner_id::text
    FROM visible v
    JOIN app.access_categories c ON c.id = v.access_category_id AND c.created_at <= $3

    UNION ALL

    SELECT DISTINCT 'tags', t.id, t.name, t.owner_id::text
    FROM visible v
    JOIN app.memory_tags mt ON mt.memory_id = v.id
    JOIN app.tags t ON t.id = mt.tag_id AND t.created_at <= $3

    UNION ALL

    SELECT DISTINCT 'collections', c.id, c.title, c.owner_id::text
    FROM visible v
    JOIN app.collection_memories cm ON cm.memory_id = v.id
    JOIN app.collections c ON c.id = cm.collection_id AND c.created_at <= $3
        AND app.can_view_collection($1, c, v.state)
)
SELECT integrity.valid, entry.kind, entry.id, entry.name, entry.owner_id
FROM integrity
LEFT JOIN LATERAL (
    SELECT kind, id::text, name, owner_id
    FROM facets
    WHERE (kind || ':' || id::text) COLLATE "C" > $2 COLLATE "C"
    ORDER BY (kind || ':' || id::text) COLLATE "C"
    LIMIT $4
) entry ON integrity.valid
`, actor, q.After, q.Cutoff, q.Limit+1, owners)
	if err != nil {
		return nil, Translate(err)
	}
	defer rows.Close()
	out := []memory.Facet{}
	for rows.Next() {
		var valid bool
		var kind, id, name, owner *string
		if err = rows.Scan(&valid, &kind, &id, &name, &owner); err != nil {
			return nil, err
		}
		if !valid {
			return nil, fault.New("dependency_unavailable")
		}
		if kind == nil {
			// The authorized directory is empty.
			continue
		}
		if id == nil || name == nil || owner == nil {
			return nil, fault.New("dependency_unavailable")
		}
		out = append(out, memory.Facet{Kind: *kind, ID: *id, Name: *name, OwnerID: *owner})
	}
	return out, Translate(rows.Err())
}
