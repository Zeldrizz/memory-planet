package memory

import "math"

// GridCell is the exact dyadic cell selected by the authorized map query.
// A point's current membership is re-evaluated when a cluster is expanded.
type GridCell struct {
	Size   float64 `json:"size"`
	Column int64   `json:"column"`
	Row    int64   `json:"row"`
}

func (g GridCell) Valid() bool {
	if math.IsNaN(g.Size) || math.IsInf(g.Size, 0) || g.Size < 360.0/(1<<28) || g.Size > 360 {
		return false
	}
	fraction, _ := math.Frexp(360 / g.Size)
	if fraction != 0.5 {
		return false
	}
	return g.Column >= 0 && g.Column <= int64(math.Floor(360/g.Size)) &&
		g.Row >= 0 && g.Row <= int64(math.Floor(180/g.Size))
}

func (b Bounds) Valid() bool {
	for _, v := range []float64{b.West, b.East, b.South, b.North} {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
	}
	return b.West >= -180 && b.West <= 180 && b.East >= -180 && b.East <= 180 &&
		b.South >= -90 && b.North <= 90 && b.South <= b.North
}
