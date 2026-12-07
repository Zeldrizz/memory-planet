// Package paging implements bounded, actor- and operation-bound keyset traversal.
package paging

import (
	"time"

	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

type Query struct {
	Limit  int
	After  string
	Cutoff time.Time
	cursor security.Cursor
}

type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor"`
}

func Decode(keys security.Keyring, actor, scope, value string, limit int, now time.Time) (Query, error) {
	if limit < 1 || limit > 100 {
		return Query{}, fault.New("invalid_request")
	}
	c := security.Cursor{Actor: actor, Filter: scope, Cutoff: now, ExpiresAt: now.Add(15 * time.Minute)}
	if value != "" {
		var err error
		c, err = keys.DecodeCursor(value, actor, scope, now)
		if err != nil || c.ID == "" || c.Cutoff.IsZero() || c.Cutoff.After(now) {
			return Query{}, fault.New("invalid_cursor")
		}
	}
	return Query{Limit: limit, After: c.ID, Cutoff: c.Cutoff, cursor: c}, nil
}

// Complete requires rows ordered by the same immutable key as the SQL seek.
// The adapter reads limit+1 rows so an empty continuation is never invented.
func Complete[T any](keys security.Keyring, q Query, rows []T, id func(T) string) (Page[T], error) {
	if rows == nil {
		rows = []T{}
	}
	page := Page[T]{Items: rows}
	if len(rows) <= q.Limit {
		return page, nil
	}
	page.Items = rows[:q.Limit]
	c := q.cursor
	c.ID = id(page.Items[len(page.Items)-1])
	var err error
	page.NextCursor, err = keys.EncodeCursor(c)
	return page, err
}
