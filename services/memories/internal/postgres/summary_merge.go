package postgres

import (
	"cmp"
	"container/heap"
	"slices"
	"sync"

	"memoryplanet/memories/internal/memory"
)

func summaryOrder(a, b memory.Summary) int {
	if result := b.CreatedAt.Compare(a.CreatedAt); result != 0 {
		return result
	}
	return cmp.Compare(b.ID, a.ID)
}

// The worst retained candidate is first, so later batches can replace it in
// O(log limit) time without retaining every primary's complete candidate set.
type summaryHeap []memory.Summary

func (h summaryHeap) Len() int           { return len(h) }
func (h summaryHeap) Less(i, j int) bool { return summaryOrder(h[i], h[j]) > 0 }
func (h summaryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *summaryHeap) Push(value any)    { *h = append(*h, value.(memory.Summary)) }
func (h *summaryHeap) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	(*h)[last] = memory.Summary{}
	*h = (*h)[:last]
	return item
}

type summaryMerge struct {
	mu         sync.Mutex
	limit      int
	candidates summaryHeap
}

func newSummaryMerge(limit int) *summaryMerge { return &summaryMerge{limit: limit} }
func (m *summaryMerge) add(items []memory.Summary) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, item := range items {
		if len(m.candidates) < m.limit {
			heap.Push(&m.candidates, item)
		} else if summaryOrder(item, m.candidates[0]) < 0 {
			m.candidates[0] = item
			heap.Fix(&m.candidates, 0)
		}
	}
}
func (m *summaryMerge) items() []memory.Summary {
	m.mu.Lock()
	defer m.mu.Unlock()
	items := slices.Clone(m.candidates)
	slices.SortFunc(items, summaryOrder)
	return items
}
