package postgres

import (
	"context"
	"time"

	"memoryplanet/memories/internal/memory"
)

// The authorized materialized relation is shared by the aggregate and cover
// selection. No hidden point influences count, bounds, centroid or a thumbnail.
func (s *Store) mapCellBatch(ctx context.Context, actor string, owners []string, filter memory.Filter,
	bounds memory.Bounds, size float64, previews bool, ids []string) ([]mapCell, error) {
	args := append(filterArgs(actor, filter), bounds.West, bounds.South, bounds.East, bounds.North, size, owners, previews, ids)
	rows, err := s.Pool.Query(ctx, `
WITH visible AS MATERIALIZED (
    SELECT m.id, m.owner_id, m.title, m.lifecycle_generation, m.created_at,
        ST_X(m.approved_location) AS x, ST_Y(m.approved_location) AS y
    FROM app.memories m
    WHERE (`+filterSQL+`)
        AND m.owner_id = ANY($24::uuid[])
        AND m.state = 'PUBLISHED'
        AND ($26::uuid[] IS NULL OR m.id = ANY($26))
        AND CASE WHEN $19::float8 <= $21::float8
            THEN m.approved_location && ST_MakeEnvelope($19, $20, $21, $22, 4326)
            ELSE m.approved_location && ST_MakeEnvelope($19, $20, 180, $22, 4326)
                OR m.approved_location && ST_MakeEnvelope(-180, $20, $21, $22, 4326)
        END
), cells AS MATERIALIZED (
    SELECT floor((x + 180) / $23::float8)::bigint AS cx,
        floor((y + 90) / $23::float8)::bigint AS cy,
        count(*)::bigint AS n,
        min(id::text) AS id, min(owner_id::text) AS owner_id,
        CASE WHEN count(*) = 1 THEN min(title) ELSE '' END AS title,
        sum(x) AS sx, sum(y) AS sy,
        min(x) AS west, min(y) AS south, max(x) AS east, max(y) AS north
    FROM visible
    GROUP BY floor((x + 180) / $23::float8), floor((y + 90) / $23::float8)
    ORDER BY cx, cy
    LIMIT 501
)
SELECT c.cx, c.cy, c.n, c.id, c.owner_id, c.title,
    c.sx, c.sy, c.west, c.south, c.east, c.north,
    cover.created_at, cover.memory_id, cover.owner_id, cover.asset_id, cover.variant_id
FROM cells c
LEFT JOIN LATERAL (
    SELECT m.created_at, m.id::text AS memory_id, chosen.owner_id, chosen.asset_id, chosen.variant_id
    FROM visible m
    CROSS JOIN LATERAL (`+memoryCoverSelection+`) chosen
    WHERE $25::boolean AND (SELECT count(*) FROM cells) <= 500
        AND floor((m.x + 180) / $23::float8) = c.cx
        AND floor((m.y + 90) / $23::float8) = c.cy
    ORDER BY m.created_at DESC, m.id DESC
    LIMIT 1
) cover ON true
ORDER BY c.cx, c.cy`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cells := []mapCell{}
	for rows.Next() {
		c := mapCell{size: size}
		var stamp *time.Time
		var id, owner, asset, variant *string
		if err = rows.Scan(&c.column, &c.row, &c.count, &c.id, &c.owner, &c.title, &c.sumX, &c.sumY,
			&c.bounds.West, &c.bounds.South, &c.bounds.East, &c.bounds.North, &stamp, &id, &owner, &asset, &variant); err != nil {
			return nil, err
		}
		if stamp != nil && id != nil && owner != nil && asset != nil && variant != nil {
			c.coverAt, c.coverID, c.cover = *stamp, *id, &memory.MapPreview{OwnerID: *owner, AssetID: *asset, VariantID: *variant}
		}
		cells = append(cells, c)
	}
	return cells, rows.Err()
}
