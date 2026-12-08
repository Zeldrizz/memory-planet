package postgres

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

// ListMemories merges bounded, ordered batches. Every requested primary must
// finish successfully; a partial page is never returned as an empty success.
func (r *RoutedReads) ListMemories(ctx context.Context, snapshot access.Snapshot, owners []string,
	filter memory.Filter, limit int, cursor string, keys security.Keyring) (memory.Page, error) {
	empty := memory.Page{Items: []memory.Summary{}}
	if limit < 1 || limit > memory.ListMaxItems {
		return empty, fault.New("invalid_request")
	}
	readable, err := requestOwners(snapshot, owners)
	if err != nil {
		return empty, err
	}
	// Bind to the requested set, including inactive owners, so lifecycle changes
	// do not silently transform a continuation into a different owner selection.
	owners = append([]string(nil), owners...)
	slices.Sort(owners)
	owners = slices.Compact(owners)
	scope, err := json.Marshal(struct {
		Purpose string
		Filter  memory.Filter
		Owners  []string
		Epoch   string
		Version int64
	}{
		Purpose: "memoryplanet/memories-list/v1",
		Filter:  filter,
		Owners:  owners,
		Epoch:   r.router.Catalog().Epoch(),
		Version: r.router.Catalog().Version(),
	})
	if err != nil {
		return empty, err
	}
	fingerprint := security.HexHash(scope)
	now := time.Now().UTC()
	position := security.Cursor{Actor: snapshot.Actor, Filter: fingerprint, Cutoff: now, CreatedAt: now,
		ID: "ffffffff-ffff-ffff-ffff-ffffffffffff", ExpiresAt: now.Add(15 * time.Minute)}
	if cursor != "" {
		position, err = keys.DecodeCursor(cursor, snapshot.Actor, fingerprint, now)
		if err != nil {
			return empty, fault.New("invalid_cursor")
		}
	}
	groups, err := r.router.Catalog().Groups(readable)
	if err != nil {
		return empty, fault.New("invalid_request")
	}
	// WithOwners pins at most 200 distinct requested owners per SQL batch.
	// Batches remain bounded even when many users happen to share one primary.
	batches := [][]string{}
	for _, group := range groups {
		for start := 0; start < len(group.Owners); start += 200 {
			batches = append(batches, group.Owners[start:min(start+200, len(group.Owners))])
		}
	}
	merged := newSummaryMerge(limit + 1)
	work, workCtx := errgroup.WithContext(ctx)
	work.SetLimit(4)
	for _, batch := range batches {
		work.Go(func() error {
			return r.withOwners(workCtx, snapshot, batch, func(store *Store) error {
				items, err := store.summaryBatch(workCtx, snapshot.Actor, batch, filter, limit+1, position)
				if err == nil {
					merged.add(items)
				}
				return err
			})
		})
	}
	if err = work.Wait(); err != nil {
		return empty, err
	}
	return summaryPage(merged.items(), limit, position, keys)
}

func (s *Store) summaryBatch(ctx context.Context, actor string, owners []string, filter memory.Filter,
	count int, position security.Cursor) ([]memory.Summary, error) {
	var cellSize any
	var column, row int64
	if filter.ClusterCell != nil {
		if !filter.ClusterCell.Valid() {
			return nil, fault.New("invalid_cursor")
		}
		cellSize, column, row = filter.ClusterCell.Size, filter.ClusterCell.Column, filter.ClusterCell.Row
	}
	args := append(filterArgs(actor, filter), position.Cutoff, position.CreatedAt, position.ID, count,
		memory.SummaryExcerptCharacters, memory.SummaryPlaceCharacters, cellSize, column, row, owners)
	rows, err := s.Pool.Query(ctx, `SELECT `+memorySummaryJSON+` FROM app.memories m
        WHERE (`+filterSQL+`) AND m.owner_id=ANY($28::uuid[])
            AND m.created_at<=$19::timestamptz
            AND (m.created_at,m.id)<($20::timestamptz,$21::uuid)
            AND ($25::float8 IS NULL OR (
                floor((ST_X(m.approved_location)+180)/$25::float8)=$26::bigint
                AND floor((ST_Y(m.approved_location)+90)/$25::float8)=$27::bigint))
        ORDER BY m.created_at DESC,m.id DESC LIMIT $22`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []memory.Summary{}
	for rows.Next() {
		var raw []byte
		var item memory.Summary
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func summaryPage(items []memory.Summary, limit int, position security.Cursor, keys security.Keyring) (memory.Page, error) {
	page := memory.Page{Items: []memory.Summary{}}
	// Reserve room for the signed continuation and JSON envelope, as on local reads.
	size := 2048 + len(`{"items":[],"next_cursor":""}`)
	for _, item := range items {
		raw, err := json.Marshal(item)
		if err != nil {
			return memory.Page{}, err
		}
		if len(page.Items) == limit || (len(page.Items) > 0 && size+len(raw)+1 > memory.ListBodyBudgetBytes) {
			last := page.Items[len(page.Items)-1]
			position.CreatedAt, position.ID = last.CreatedAt, last.ID
			page.NextCursor, err = keys.EncodeCursor(position)
			if err != nil || len(page.NextCursor) > 2048 {
				return memory.Page{}, fault.New("internal_error")
			}
			return page, nil
		}
		if size+len(raw)+1 > memory.ListBodyBudgetBytes {
			return memory.Page{}, fault.New("internal_error")
		}
		page.Items = append(page.Items, item)
		size += len(raw) + 1
	}
	return page, nil
}
