package postgres

import (
	"context"
	"encoding/json"
	"time"

	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

type coverRow struct {
	CreatedAt time.Time
	ID        string
	Preview   memory.MapPreview
}

func (r *RoutedReads) ClusterPreviews(ctx context.Context, snapshot access.Snapshot, owners []string,
	token, cursor string, limit int, keys security.Keyring) (memory.PreviewPage, error) {
	empty := memory.PreviewPage{Items: []memory.MapPreview{}}
	if limit < 1 || limit > memory.ClusterPreviewMaxItems {
		return empty, fault.New("invalid_request")
	}
	filter, err := r.clusterFilter(snapshot.Actor, owners, token, keys)
	if err != nil {
		return empty, err
	}
	readable, err := requestOwners(snapshot, owners)
	if err != nil {
		return empty, err
	}
	raw, _ := json.Marshal(struct {
		Purpose string
		Filter  memory.Filter
		Route   string
	}{"memoryplanet/routed-cluster-previews/v1", filter, r.ownerRouteKey(owners)})
	fingerprint := security.HexHash(raw)
	now := time.Now().UTC()
	position := security.Cursor{Actor: snapshot.Actor, Filter: fingerprint, Cutoff: now, CreatedAt: now,
		ID: "ffffffff-ffff-ffff-ffff-ffffffffffff", ExpiresAt: now.Add(15 * time.Minute)}
	if cursor != "" {
		position, err = keys.DecodeCursor(cursor, snapshot.Actor, fingerprint, now)
		if err != nil || position.Cutoff.IsZero() || position.Cutoff.After(now) || position.CreatedAt.After(position.Cutoff) || !canonicalID(position.ID) {
			return empty, fault.New("invalid_cursor")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	merged := newBoundedMerge(limit+1, func(a, b coverRow) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		if a.ID > b.ID {
			return -1
		}
		if a.ID < b.ID {
			return 1
		}
		return 0
	})
	err = r.visitOwnerBatches(ctx, snapshot, readable, func(ctx context.Context, store *Store, batch []string) error {
		rows, err := store.coverBatch(ctx, snapshot.Actor, batch, filter, position, limit+1)
		if err == nil {
			merged.add(rows)
		}
		return err
	})
	if err != nil {
		return empty, err
	}
	rows := merged.items()
	page := empty
	for i, row := range rows {
		if i == limit {
			last := rows[i-1]
			position.CreatedAt, position.ID = last.CreatedAt, last.ID
			page.NextCursor, err = keys.EncodeCursor(position)
			return page, err
		}
		page.Items = append(page.Items, row.Preview)
	}
	return page, nil
}

func (s *Store) coverBatch(ctx context.Context, actor string, owners []string, filter memory.Filter,
	position security.Cursor, count int) ([]coverRow, error) {
	cell := filter.ClusterCell
	args := append(filterArgs(actor, filter), position.Cutoff, position.CreatedAt, position.ID, count, owners, cell.Size, cell.Column, cell.Row)
	rows, err := s.Pool.Query(ctx, `SELECT m.created_at,m.id::text,cover.owner_id,cover.asset_id,cover.variant_id
 FROM app.memories m CROSS JOIN LATERAL (`+memoryCoverSelection+`) cover
 WHERE (`+filterSQL+`) AND m.owner_id=ANY($23::uuid[])
  AND m.created_at<=$19::timestamptz AND (m.created_at,m.id)<($20::timestamptz,$21::uuid)
  AND floor((ST_X(m.approved_location)+180)/$24::float8)=$25::bigint
  AND floor((ST_Y(m.approved_location)+90)/$24::float8)=$26::bigint
 ORDER BY m.created_at DESC,m.id DESC LIMIT $22`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []coverRow{}
	for rows.Next() {
		var row coverRow
		if err = rows.Scan(&row.CreatedAt, &row.ID, &row.Preview.OwnerID, &row.Preview.AssetID, &row.Preview.VariantID); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
