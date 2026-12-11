package postgres

import (
	"container/heap"
	"slices"
	"sync"
)

// The worst retained candidate is first. Each batch can replace it without
// retaining every primary's result, so memory is bounded by the requested page.
type boundedMerge[T any] struct {
	mu         sync.Mutex
	limit      int
	compare    func(T, T) int
	candidates []T
}

func newBoundedMerge[T any](limit int, compare func(T, T) int) *boundedMerge[T] {
	return &boundedMerge[T]{limit: limit, compare: compare}
}
func (m *boundedMerge[T]) Len() int           { return len(m.candidates) }
func (m *boundedMerge[T]) Less(i, j int) bool { return m.compare(m.candidates[i], m.candidates[j]) > 0 }
func (m *boundedMerge[T]) Swap(i, j int) {
	m.candidates[i], m.candidates[j] = m.candidates[j], m.candidates[i]
}
func (m *boundedMerge[T]) Push(value any) { m.candidates = append(m.candidates, value.(T)) }
func (m *boundedMerge[T]) Pop() any {
	last := len(m.candidates) - 1
	item := m.candidates[last]
	var zero T
	m.candidates[last] = zero
	m.candidates = m.candidates[:last]
	return item
}

func (m *boundedMerge[T]) add(items []T) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, item := range items {
		if len(m.candidates) < m.limit {
			heap.Push(m, item)
		} else if m.compare(item, m.candidates[0]) < 0 {
			m.candidates[0] = item
			heap.Fix(m, 0)
		}
	}
}
func (m *boundedMerge[T]) items() []T {
	m.mu.Lock()
	defer m.mu.Unlock()
	items := slices.Clone(m.candidates)
	slices.SortFunc(items, m.compare)
	return items
}
