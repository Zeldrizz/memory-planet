package postgres

import (
	"context"
	"encoding/json"
	"memoryplanet/memories/internal/memory"
)

// One query supplies covers for every memory in the pins and clusters. Reapply the complete
// map filter and candidate restriction before choosing one cover per memory;
// a nearby private or filtered-out record must never appear in the slideshow.
func (s *Store) mapPreviews(ctx context.Context, actor string, filter memory.Filter, items []memory.MapItem, candidates []string) error {
	if len(items) == 0 {
		return nil
	}
	type group struct {
		Index    int     `json:"index"`
		MemoryID *string `json:"memory_id"`
		West     float64 `json:"west"`
		South    float64 `json:"south"`
		East     float64 `json:"east"`
		North    float64 `json:"north"`
	}
	groups := make([]group, len(items))
	for i := range items {
		item := &items[i]
		groups[i] = group{Index: i, West: item.Bounds.West, South: item.Bounds.South, East: item.Bounds.East, North: item.Bounds.North}
		if item.Type == "pin" {
			groups[i].MemoryID = &item.ID
		}
	}
	encoded, err := json.Marshal(groups)
	if err != nil {
		return err
	}
	args := append(filterArgs(actor, filter), encoded, candidates)
	rows, err := s.Pool.Query(ctx, `
        SELECT g.index, cover.asset_id, cover.variant_id
        FROM jsonb_to_recordset($19::jsonb) AS g(index int, memory_id uuid,
            west float8, south float8, east float8, north float8)
        CROSS JOIN LATERAL (
            SELECT chosen.asset_id, chosen.variant_id, m.created_at, m.id
            FROM app.memories m
            CROSS JOIN LATERAL (
                SELECT a.id::text AS asset_id, variant->>'id' AS variant_id
                FROM app.attachment_slots a
                CROSS JOIN LATERAL jsonb_array_elements(coalesce(a.descriptor->'variants','[]'::jsonb)) variant
                WHERE a.memory_id=m.id AND a.state='READY' AND NOT a.terminal
                    AND a.memory_generation=m.lifecycle_generation
                    AND ((a.kind='IMAGE' AND variant->>'role' IN ('THUMBNAIL','DISPLAY'))
                        OR (a.kind='VIDEO' AND variant->>'role'='POSTER'))
                ORDER BY CASE WHEN a.kind='IMAGE' THEN 0 ELSE 1 END, a.position, a.id,
                    CASE WHEN variant->>'role'='THUMBNAIL' THEN 0 ELSE 1 END
                LIMIT 1
            ) chosen
            WHERE (`+filterSQL+`)
                AND m.state='PUBLISHED'
                AND (g.memory_id IS NULL OR m.id=g.memory_id)
                AND ($20::uuid[] IS NULL OR m.id=ANY($20::uuid[]))
                AND m.approved_location && ST_MakeEnvelope(g.west,g.south,g.east,g.north,4326)
            ORDER BY m.created_at DESC, m.id
        ) cover
        ORDER BY g.index, cover.created_at DESC, cover.id`, args...)
	if err != nil {
		return Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var index int
		var preview memory.MapPreview
		if err = rows.Scan(&index, &preview.AssetID, &preview.VariantID); err != nil {
			return err
		}
		item := &items[index]
		if item.Type == "pin" {
			item.Preview = &preview
		} else {
			item.Previews = append(item.Previews, preview)
		}
	}
	return Translate(rows.Err())
}
