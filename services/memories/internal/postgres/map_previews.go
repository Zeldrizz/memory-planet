package postgres

import (
	"context"
	"encoding/json"

	"memoryplanet/memories/internal/memory"
)

// Initial map replies contain one cover per group. Further covers come from
// the paged cluster projection; a dense cluster must not inflate this reply.
func (s *Store) mapPreviews(ctx context.Context, actor string, filter memory.Filter, items []memory.MapItem, candidates []string) error {
	if len(items) == 0 {
		return nil
	}
	type group struct {
		Index    int     `json:"index"`
		MemoryID *string `json:"memory_id"`
		Size     float64 `json:"size"`
		Column   int64   `json:"column"`
		Row      int64   `json:"row"`
	}
	groups := make([]group, len(items))
	for i := range items {
		item := &items[i]
		groups[i] = group{Index: i, Size: item.Grid.Size, Column: item.Grid.Column, Row: item.Grid.Row}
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
        SELECT g.index, cover.owner_id, cover.asset_id, cover.variant_id
        FROM jsonb_to_recordset($19::jsonb) AS g(index int,memory_id uuid,size float8,"column" bigint,row bigint)
        CROSS JOIN LATERAL (
            SELECT chosen.owner_id, chosen.asset_id, chosen.variant_id
            FROM app.memories m
            CROSS JOIN LATERAL (`+memoryCoverSelection+`) chosen
            WHERE (`+filterSQL+`)
                AND m.state='PUBLISHED'
                AND (g.memory_id IS NULL OR m.id=g.memory_id)
                AND ($20::uuid[] IS NULL OR m.id=ANY($20::uuid[]))
                AND m.approved_location && ST_MakeEnvelope(
                    g."column"*g.size-180, g.row*g.size-90,
                    least(180,(g."column"+1)*g.size-180), least(90,(g.row+1)*g.size-90),4326)
                AND floor((ST_X(m.approved_location)+180)/g.size)=g."column"
                AND floor((ST_Y(m.approved_location)+90)/g.size)=g.row
            ORDER BY m.created_at DESC,m.id DESC
            LIMIT 1
        ) cover
        ORDER BY g.index`, args...)
	if err != nil {
		return Translate(err)
	}
	defer rows.Close()
	for rows.Next() {
		var index int
		var preview memory.MapPreview
		if err = rows.Scan(&index, &preview.OwnerID, &preview.AssetID, &preview.VariantID); err != nil {
			return err
		}
		item := &items[index]
		if item.Type == "pin" {
			item.Preview = &preview
		} else {
			item.Previews = []memory.MapPreview{preview}
		}
	}
	return Translate(rows.Err())
}
