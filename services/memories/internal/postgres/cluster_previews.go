package postgres

import (
	"context"
	"encoding/json"
	"time"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// ClusterPreviews reapplies current authorization before selecting covers.
// Signed grid/viewport scope is shared with expansion; page cursors use a
// separate fingerprint so a summary cursor cannot be replayed as a cover page.
func (s *Store) ClusterPreviews(ctx context.Context, actor, token, cursor string, limit int, keys security.Keyring) (memory.PreviewPage, error) {
	page := memory.PreviewPage{Items: []memory.MapPreview{}}
	if limit < 1 || limit > memory.ClusterPreviewMaxItems {
		return page, fault.New("invalid_request")
	}
	filter, err := decodeClusterFilter(actor, token, keys)
	if err != nil {
		return page, err
	}
	encoded, err := json.Marshal(filter)
	if err != nil {
		return page, err
	}
	now := time.Now().UTC()
	fingerprint := "cluster-previews:" + security.HexHash(encoded)
	position := security.Cursor{Actor: actor, Filter: fingerprint,
		ID: "ffffffff-ffff-ffff-ffff-ffffffffffff", ExpiresAt: now.Add(15 * time.Minute)}
	var cutoff, after any
	if cursor != "" {
		position, err = keys.DecodeCursor(cursor, actor, fingerprint, now)
		if err != nil {
			return page, fault.New("invalid_cursor")
		}
		cutoff, after = position.Cutoff, position.CreatedAt
	}
	cell := filter.ClusterCell
	args := append(filterArgs(actor, filter), cutoff, after, position.ID, limit+1, cell.Size, cell.Column, cell.Row)
	rows, err := s.Pool.Query(ctx, `
        SELECT statement_timestamp(), m.created_at, m.id, cover.owner_id, cover.asset_id, cover.variant_id
        FROM app.memories m
        CROSS JOIN LATERAL (`+memoryCoverSelection+`) cover
        WHERE (`+filterSQL+`)
            AND m.created_at <= coalesce($19::timestamptz,statement_timestamp())
            AND (m.created_at,m.id) < (coalesce($20::timestamptz,statement_timestamp()),$21::uuid)
            AND m.approved_location && ST_MakeEnvelope(
                $24::bigint*$23::float8-180, $25::bigint*$23::float8-90,
                least(180,($24::bigint+1)*$23::float8-180), least(90,($25::bigint+1)*$23::float8-90),4326)
            AND floor((ST_X(m.approved_location)+180)/$23::float8)=$24::bigint
            AND floor((ST_Y(m.approved_location)+90)/$23::float8)=$25::bigint
        ORDER BY m.created_at DESC,m.id DESC
        LIMIT $22`, args...)
	if err != nil {
		return page, Translate(err)
	}
	defer rows.Close()
	more := false
	for rows.Next() {
		var databaseTime, created time.Time
		var id string
		var item memory.MapPreview
		if err = rows.Scan(&databaseTime, &created, &id, &item.OwnerID, &item.AssetID, &item.VariantID); err != nil {
			return page, err
		}
		if len(page.Items) == limit {
			more = true
			break
		}
		if position.Cutoff.IsZero() {
			position.Cutoff = databaseTime
		}
		page.Items = append(page.Items, item)
		position.CreatedAt, position.ID = created, id
	}
	if err = rows.Err(); err != nil {
		return page, Translate(err)
	}
	if more {
		page.NextCursor, err = keys.EncodeCursor(position)
	}
	return page, err
}
