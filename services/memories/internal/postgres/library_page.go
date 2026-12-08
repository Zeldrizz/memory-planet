package postgres

import (
	"context"
	"encoding/json"
	"time"

	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

const libraryBodyBudgetBytes = 120000

func libraryQuery(keys security.Keyring, actor string, kind library.Kind, shared bool,
	owners []string, epoch string, version int64, limit int, cursor string) (paging.Query, error) {
	if libraryTable(kind) == "" || (shared && kind != library.Collection) {
		return paging.Query{}, fault.New("invalid_request")
	}
	raw, err := json.Marshal(struct {
		Purpose string
		Kind    library.Kind
		Shared  bool
		Owners  []string
		Epoch   string
		Version int64
	}{"memoryplanet/library/v1", kind, shared, owners, epoch, version})
	if err != nil {
		return paging.Query{}, err
	}
	q, err := paging.Decode(keys, actor, security.HexHash(raw), cursor, limit, time.Now().UTC())
	if err == nil && q.After != "" && !canonicalID(q.After) {
		err = fault.New("invalid_cursor")
	}
	return q, err
}

// Complete fewer rows when their full JSON reaches the wire budget. The omitted
// candidate is still present, so the cursor continues after the last issued row.
func libraryPage(keys security.Keyring, q paging.Query, rows []library.Node) (paging.Page[library.Node], error) {
	size := 2048 + len(`{"items":[],"next_cursor":""}`)
	count := 0
	for _, row := range rows {
		if count == q.Limit {
			break
		}
		raw, err := json.Marshal(row)
		if err != nil {
			return paging.Page[library.Node]{}, err
		}
		if size+len(raw)+1 > libraryBodyBudgetBytes {
			if count == 0 {
				return paging.Page[library.Node]{}, fault.New("dependency_unavailable")
			}
			break
		}
		size += len(raw) + 1
		count++
	}
	if count < len(rows) {
		q.Limit = count
	}
	page, err := paging.Complete(keys, q, rows, func(node library.Node) string { return node.ID })
	if err != nil || len(page.NextCursor) > 2048 {
		return paging.Page[library.Node]{}, fault.New("internal_error")
	}
	return page, nil
}

func (s *Store) ListLibrary(ctx context.Context, actor string, kind library.Kind, shared bool,
	limit int, cursor string, keys security.Keyring) (paging.Page[library.Node], error) {
	q, err := libraryQuery(keys, actor, kind, shared, nil, s.Epoch, 0, limit, cursor)
	if err != nil {
		return paging.Page[library.Node]{}, err
	}
	rows, err := s.libraryRows(ctx, actor, kind, "", q, shared, nil)
	if err != nil {
		return paging.Page[library.Node]{}, err
	}
	return libraryPage(keys, q, rows)
}
