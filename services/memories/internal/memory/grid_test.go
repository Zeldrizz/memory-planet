package memory

import (
	"math"
	"testing"
)

func TestGridAndViewportBounds(t *testing.T) {
	for _, g := range []GridCell{{45, 4, 2}, {360, 0, 0}, {360.0 / (1 << 28), 1 << 28, 1 << 27}} {
		if !g.Valid() {
			t.Fatalf("valid grid rejected: %+v", g)
		}
	}
	for _, g := range []GridCell{{0, 0, 0}, {3, 0, 0}, {math.NaN(), 0, 0}, {math.Inf(1), 0, 0}, {1e-20, 0, 0}, {720, 0, 0}, {45, -1, 0}, {45, 9, 0}, {45, 0, 5}} {
		if g.Valid() {
			t.Fatalf("invalid grid accepted: %+v", g)
		}
	}
	if !(Bounds{-180, -90, 180, 90}).Valid() || !(Bounds{170, -10, -170, 10}).Valid() {
		t.Fatal("world/dateline viewport rejected")
	}
	for _, b := range []Bounds{{-181, -90, 180, 90}, {-180, 20, 180, 10}, {math.NaN(), 0, 1, 1}} {
		if b.Valid() {
			t.Fatal("invalid viewport accepted")
		}
	}
}
