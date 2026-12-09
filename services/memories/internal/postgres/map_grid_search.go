package postgres

import "memoryplanet/platform/fault"

// Dyadic cells only merge as the level grows. Search for the finest grid within
// the cell budget instead of issuing every intervening SQL aggregation. The
// callback still reads and authorizes every owner at each visited level.
func firstMapGrid(last int, read func(int) (*mapCellMerge, error)) (int, *mapCellMerge, error) {
	finest, err := read(0)
	if err != nil {
		return 0, nil, err
	}
	if !finest.overflow {
		return 0, finest, nil
	}
	if last < 1 {
		return 0, nil, fault.New("dependency_unavailable")
	}
	coarsest, err := read(last)
	if err != nil {
		return 0, nil, err
	}
	if coarsest.overflow {
		return 0, nil, fault.New("dependency_unavailable")
	}
	low, high := 0, last
	best := coarsest
	for high-low > 1 {
		middle := low + (high-low)/2
		cells, err := read(middle)
		if err != nil {
			return 0, nil, err
		}
		if cells.overflow {
			low = middle
		} else {
			high, best = middle, cells
		}
	}
	return high, best, nil
}
