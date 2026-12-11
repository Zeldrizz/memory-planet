package postgres

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"memoryplanet/memories/internal/memory"
)

func cloudGrid(points [][2]float64, last, level int) *mapCellMerge {
	size := math.Ldexp(360, level-last)
	byCell := map[mapCellKey]mapCell{}
	for _, point := range points {
		x, y := point[0], point[1]
		key := mapCellKey{int64(math.Floor((x + 180) / size)), int64(math.Floor((y + 90) / size))}
		cell, present := byCell[key]
		if !present {
			cell = mapCell{size: size, column: key.column, row: key.row,
				id: "f1ab3059-ff7c-4c7f-88e8-e1111ccce522", owner: "d5abb6fe-d06b-44ad-884f-a749212518a7",
				bounds: memory.Bounds{West: x, East: x, South: y, North: y}}
		}
		cell.count++
		cell.sumX, cell.sumY = cell.sumX+x, cell.sumY+y
		cell.bounds = memory.Bounds{West: min(cell.bounds.West, x), East: max(cell.bounds.East, x),
			South: min(cell.bounds.South, y), North: max(cell.bounds.North, y)}
		byCell[key] = cell
	}
	cells := make([]mapCell, 0, len(byCell))
	for _, cell := range byCell {
		cells = append(cells, cell)
	}
	merged := newMapCellMerge()
	if err := merged.add(cells); err != nil {
		panic(err)
	}
	return merged
}

func TestMapGridSearchMatchesFinestCompleteGrid(t *testing.T) {
	points := [][2]float64{{-180, -90}, {180, 90}, {180, -90}, {-180, 90}, {0, 0}}
	for i := range 531 {
		points = append(points, [2]float64{-170 + float64(i)*0.6, -70 + float64(i%140)})
	}
	for _, last := range []int{3, 10, 28} {
		t.Run(fmt.Sprint(last), func(t *testing.T) {
			// Exhaustive geometry is the oracle; no SQL rows or cells may be clipped.
			expected := 0
			for cloudGrid(points, last, expected).overflow {
				expected++
			}
			visited := map[int]bool{}
			level, merged, err := firstMapGrid(last, func(level int) (*mapCellMerge, error) {
				if visited[level] {
					t.Fatal("same grid queried twice", level)
				}
				visited[level] = true
				return cloudGrid(points, last, level), nil
			})
			if err != nil || level != expected || merged == nil || merged.overflow {
				t.Fatal("finest complete grid changed", level, expected, err)
			}
			total := 0
			for _, cell := range merged.items() {
				total += cell.count
			}
			if total != len(points) || len(merged.items()) > mapCellLimit || len(visited) > 2+int(math.Ceil(math.Log2(float64(last)))) {
				t.Fatal("count, cell limit or logarithmic search bound changed", total, len(visited))
			}
		})
	}
	calls := 0
	level, cells, err := firstMapGrid(28, func(level int) (*mapCellMerge, error) {
		calls++
		return cloudGrid([][2]float64{{69, 41}, {70, 42}}, 28, level), nil
	})
	if err != nil || level != 0 || calls != 1 || len(cells.items()) != 2 {
		t.Fatal("sparse map lost its original detail", level, calls, err)
	}
}

func TestMapGridSearchDoesNotHideFailedReads(t *testing.T) {
	failure := errors.New("controlled read failure")
	for _, failAt := range []int{0, 28, 14} {
		_, cells, err := firstMapGrid(28, func(level int) (*mapCellMerge, error) {
			if level == failAt {
				return nil, failure
			}
			return &mapCellMerge{overflow: level < 20}, nil
		})
		if !errors.Is(err, failure) || cells != nil {
			t.Fatal("failed owner read was treated as a coarser successful map", failAt, err)
		}
	}
}
