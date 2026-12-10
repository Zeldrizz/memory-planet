package postgres

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/memory"
)

func TestMapCellMergeUsesWeightedSumsAndNewestCover(t *testing.T) {
	ownerA, ownerB := uuid.NewString(), uuid.NewString()
	a := mapCell{size: 45, column: 4, row: 2, count: 2, id: uuid.NewString(), owner: ownerA, sumX: 4, sumY: 8, bounds: memory.Bounds{West: 1, South: 3, East: 3, North: 5},
		coverAt: time.Unix(1, 0), coverID: uuid.NewString(), cover: &memory.MapPreview{OwnerID: ownerA, AssetID: "a"}}
	b := a
	b.owner = ownerB
	b.count = 1
	b.sumX = 8
	b.sumY = 2
	b.bounds = memory.Bounds{West: 8, South: 2, East: 8, North: 2}
	b.coverAt = time.Unix(2, 0)
	b.cover = &memory.MapPreview{OwnerID: ownerB, AssetID: "b"}
	merged := newMapCellMerge()
	if err := merged.add([]mapCell{a, b}); err != nil {
		t.Fatal(err)
	}
	items := merged.items()
	if len(items) != 1 || items[0].count != 3 || items[0].sumX != 12 || items[0].sumY != 10 || items[0].cover.AssetID != "b" || items[0].cover.OwnerID != ownerB || items[0].bounds.West != 1 || items[0].bounds.East != 8 {
		t.Fatal(items)
	}
	bad := a
	bad.sumX = math.NaN()
	if merged.add([]mapCell{bad}) == nil {
		t.Fatal("invalid aggregate accepted")
	}
}

func TestMapCellMergeMarksOverflowInsteadOfReturningFirstCells(t *testing.T) {
	cells := make([]mapCell, mapCellLimit+1)
	merged := newMapCellMerge()
	if err := merged.add(cells); err != nil || !merged.overflow {
		t.Fatal("truncated primary not marked", err)
	}
	// This is a technical wire bound. The coordinator must retry at a coarser
	// level; these rows must never become a response claiming complete coverage.
	if len(merged.cells) != 0 {
		t.Fatal("partial primary retained")
	}
}

func TestMapCellMergeConcurrentBatchesAndGlobalOverflow(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	merged := newMapCellMerge()
	var work sync.WaitGroup
	for range 20 {
		work.Go(func() {
			c := mapCell{size: 45, column: 4, row: 2, count: 1, id: id, owner: owner, sumX: 1, sumY: 2, bounds: memory.Bounds{West: 1, South: 2, East: 1, North: 2}}
			if err := merged.add([]mapCell{c}); err != nil {
				t.Error(err)
			}
		})
	}
	work.Wait()
	if cells := merged.items(); len(cells) != 1 || cells[0].count != 20 || cells[0].sumX != 20 || cells[0].sumY != 40 {
		t.Fatal(cells)
	}
	merged = newMapCellMerge()
	for batch := range 2 {
		cells := make([]mapCell, 300)
		for i := range cells {
			cells[i] = mapCell{size: 360.0 / 1024, column: int64(batch*300 + i), row: 0, count: 1, id: id, owner: owner, bounds: memory.Bounds{}}
		}
		if err := merged.add(cells); err != nil {
			t.Fatal(err)
		}
	}
	if !merged.overflow || len(merged.cells) != mapCellLimit+1 {
		t.Fatal("global cell overflow lost", merged.overflow, len(merged.cells))
	}
}
