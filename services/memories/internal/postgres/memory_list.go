package postgres

import (
	"context"
	"encoding/json"
	"time"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

func (s *Store) ListMemories(ctx context.Context, actor string, filter memory.Filter, limit int, cursor string, keys security.Keyring) (memory.Page, error) {
	page := memory.Page{Items: []memory.Summary{}}
	if limit < 1 || limit > memory.ListMaxItems {
		return page, fault.New("invalid_request")
	}
	encoded, err := json.Marshal(filter)
	if err != nil {
		return page, err
	}
	fingerprint := security.HexHash(encoded)
	now := time.Now().UTC()
	position := security.Cursor{
		Actor: actor, Filter: fingerprint,
		ID: "ffffffff-ffff-ffff-ffff-ffffffffffff", ExpiresAt: now.Add(15 * time.Minute),
	}
	if cursor != "" {
		position, err = keys.DecodeCursor(cursor, actor, fingerprint, now)
		if err != nil {
			return page, fault.New("invalid_cursor")
		}
	}
	var cellSize any
	var column, row int64
	if filter.ClusterCell != nil {
		if !filter.ClusterCell.Valid() {
			return page, fault.New("invalid_cursor")
		}
		cellSize, column, row = filter.ClusterCell.Size, filter.ClusterCell.Column, filter.ClusterCell.Row
	}
	var cutoff, after any
	if cursor != "" {
		cutoff, after = position.Cutoff, position.CreatedAt
	}
	args := append(filterArgs(actor, filter), cutoff, after, position.ID, limit+1,
		memory.SummaryExcerptCharacters, memory.SummaryPlaceCharacters, cellSize, column, row)
	rows, err := s.Pool.Query(ctx, `SELECT statement_timestamp(), `+memorySummaryJSON+` FROM app.memories m
        WHERE (`+filterSQL+`)
            AND m.created_at <= coalesce($19::timestamptz,statement_timestamp())
            AND (m.created_at,m.id) < (coalesce($20::timestamptz,statement_timestamp()),$21::uuid)
            AND ($25::float8 IS NULL OR (
                floor((ST_X(m.approved_location)+180)/$25::float8)=$26::bigint
                AND floor((ST_Y(m.approved_location)+90)/$25::float8)=$27::bigint
            ))
        ORDER BY m.created_at DESC,m.id DESC
        LIMIT $22`, args...)
	if err != nil {
		return page, Translate(err)
	}
	defer rows.Close()
	// Include enough room for the signed continuation and JSON envelope. The
	// encoded row length also accounts for HTML escaping and multi-byte text.
	bodyBytes := 2048 + len(`{"items":[],"next_cursor":""}`)
	more := false
	for rows.Next() {
		var raw []byte
		var databaseTime time.Time
		var item memory.Summary
		if err = rows.Scan(&databaseTime, &raw); err != nil {
			return page, err
		}
		if err = json.Unmarshal(raw, &item); err != nil {
			return page, err
		}
		wire, err := json.Marshal(item)
		if err != nil {
			return page, err
		}
		if len(page.Items) == limit || (len(page.Items) > 0 && bodyBytes+len(wire)+1 > memory.ListBodyBudgetBytes) {
			more = true
			break
		}
		if bodyBytes+len(wire)+1 > memory.ListBodyBudgetBytes {
			return page, fault.New("internal_error")
		}
		if position.Cutoff.IsZero() {
			position.Cutoff = databaseTime
		}
		page.Items = append(page.Items, item)
		bodyBytes += len(wire) + 1
	}
	if err = rows.Err(); err != nil {
		return page, Translate(err)
	}
	if more {
		last := page.Items[len(page.Items)-1]
		position.CreatedAt, position.ID = last.CreatedAt, last.ID
		page.NextCursor, err = keys.EncodeCursor(position)
		if err == nil && len(page.NextCursor) > 2048 {
			return memory.Page{}, fault.New("internal_error")
		}
	}
	return page, err
}
