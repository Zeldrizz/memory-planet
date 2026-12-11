package scenario

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func sampleBaseline() Baseline {
	b := Baseline{Version: 1, Namespace: uuid.NewString(), OwnerID: uuid.NewString(), TagID: uuid.NewString(),
		Bounds: Bounds{West: 69.20, East: 69.24, South: 41.25, North: 41.29}, Zoom: 13}
	for i := 0; i < LibraryPageSize; i++ {
		b.Records = append(b.Records, Record{ID: uuid.NewString(), Title: fmt.Sprintf("Control memory %02d", i), Body: fmt.Sprintf("Saved control text %02d.", i),
			Point: Point{Lon: 69.21 + float64(i%10)*0.001, Lat: 41.26 + float64(i/10)*0.001}})
	}
	return b
}

func TestBaselineRejectsIncompleteAmbiguousAndUnboundedInputs(t *testing.T) {
	good := sampleBaseline()
	raw, err := json.Marshal(good)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeBaseline(strings.NewReader(string(raw))); err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{string(raw) + "{}", string(raw) + strings.Repeat(" ", 256<<10), `{"version":1,"unknown":true}`} {
		if _, err = DecodeBaseline(strings.NewReader(input)); err == nil {
			t.Fatal("invalid or oversized manifest accepted")
		}
	}
	cases := map[string]func(*Baseline){
		"missing record":      func(b *Baseline) { b.Records = b.Records[:49] },
		"duplicate identity":  func(b *Baseline) { b.Records[1].ID = b.Records[0].ID },
		"outside viewport":    func(b *Baseline) { b.Records[0].Point.Lon = 70 },
		"nonfinite point":     func(b *Baseline) { b.Records[0].Point.Lat = math.NaN() },
		"unknown owner":       func(b *Baseline) { b.OwnerID = uuid.Nil.String() },
		"empty viewport":      func(b *Baseline) { b.Bounds.South = b.Bounds.North },
		"empty expected text": func(b *Baseline) { b.Records[0].Body = "" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			b := sampleBaseline()
			change(&b)
			if b.Validate() == nil {
				t.Fatal("invalid manifest accepted")
			}
		})
	}
}
