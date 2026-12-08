package postgres

import (
	"cmp"

	"memoryplanet/memories/internal/memory"
)

func summaryOrder(a, b memory.Summary) int {
	if result := b.CreatedAt.Compare(a.CreatedAt); result != 0 {
		return result
	}
	return cmp.Compare(b.ID, a.ID)
}

func newSummaryMerge(limit int) *boundedMerge[memory.Summary] {
	return newBoundedMerge(limit, summaryOrder)
}
