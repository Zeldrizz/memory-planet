package postgres

import (
	"encoding/json"

	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

const projectionBodyBudgetBytes = 120000

func projectionPage[T any](keys security.Keyring, q paging.Query, rows []T, key func(T) string) (paging.Page[T], error) {
	// Include the grouped facet envelope as well as a maximum-size cursor.
	size, count := 256+2048, 0
	for _, row := range rows {
		if count == q.Limit {
			break
		}
		raw, err := json.Marshal(row)
		if err != nil {
			return paging.Page[T]{}, err
		}
		if size+len(raw)+1 > projectionBodyBudgetBytes {
			if count == 0 {
				return paging.Page[T]{}, fault.New("dependency_unavailable")
			}
			break
		}
		size += len(raw) + 1
		count++
	}
	if count < len(rows) {
		q.Limit = count
	}
	page, err := paging.Complete(keys, q, rows, key)
	if err != nil || len(page.NextCursor) > 2048 {
		return paging.Page[T]{}, fault.New("internal_error")
	}
	return page, nil
}
