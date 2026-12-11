package postgres

import (
	"cmp"
	"math"
	"slices"
	"sync"
	"time"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

type mapCell struct {
	size             float64
	column, row      int64
	count            int
	id, owner, title string
	sumX, sumY       float64
	bounds           memory.Bounds
	cover            *memory.MapPreview
	coverAt          time.Time
	coverID          string
}
type mapCellKey struct{ column, row int64 }
type mapCellMerge struct {
	mu       sync.Mutex
	cells    map[mapCellKey]mapCell
	overflow bool
}

func newMapCellMerge() *mapCellMerge { return &mapCellMerge{cells: map[mapCellKey]mapCell{}} }
func (m *mapCellMerge) add(cells []mapCell) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(cells) > mapCellLimit {
		m.overflow = true
		return nil
	}
	if m.overflow {
		return nil
	}
	for _, c := range cells {
		if c.count <= 0 || !canonicalID(c.id) || !canonicalID(c.owner) ||
			!(memory.GridCell{Size: c.size, Column: c.column, Row: c.row}).Valid() || !c.bounds.Valid() ||
			math.IsNaN(c.sumX) || math.IsNaN(c.sumY) || math.IsInf(c.sumX, 0) || math.IsInf(c.sumY, 0) {
			return fault.New("dependency_unavailable")
		}
		key := mapCellKey{c.column, c.row}
		previous, ok := m.cells[key]
		if ok {
			if previous.size != c.size || c.count > int(^uint(0)>>1)-previous.count {
				return fault.New("dependency_unavailable")
			}
			previous.count += c.count
			previous.sumX += c.sumX
			previous.sumY += c.sumY
			previous.bounds = memory.Bounds{West: min(previous.bounds.West, c.bounds.West), South: min(previous.bounds.South, c.bounds.South),
				East: max(previous.bounds.East, c.bounds.East), North: max(previous.bounds.North, c.bounds.North)}
			if c.cover != nil && (previous.cover == nil || c.coverAt.After(previous.coverAt) || c.coverAt.Equal(previous.coverAt) && c.coverID > previous.coverID) {
				previous.cover, previous.coverAt, previous.coverID = c.cover, c.coverAt, c.coverID
			}
			m.cells[key] = previous
		} else {
			m.cells[key] = c
			if len(m.cells) > mapCellLimit {
				m.overflow = true
				return nil
			}
		}
	}
	return nil
}
func (m *mapCellMerge) items() []mapCell {
	cells := make([]mapCell, 0, len(m.cells))
	for _, cell := range m.cells {
		cells = append(cells, cell)
	}
	slices.SortFunc(cells, func(a, b mapCell) int {
		if order := cmp.Compare(a.column, b.column); order != 0 {
			return order
		}
		return cmp.Compare(a.row, b.row)
	})
	return cells
}
