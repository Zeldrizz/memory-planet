package memory

import (
	"encoding/json"
	"testing"
)

func TestWallClockNeedsExplicitAmbiguityResolution(t *testing.T) {
	for _, wall := range []string{"2026-03-08T02:30:00", "2026-11-01T01:30:00"} {
		c := CaptureTime{
			Local:     wall,
			Timezone:  "America/New_York",
			Status:    "KNOWN_ZONE",
			Precision: "INSTANT",
		}
		if c.Validate() == nil {
			t.Fatal("invalid or ambiguous clock silently resolved", wall)
		}
	}
	offset := -300
	c := CaptureTime{
		Local:     "2026-11-01T01:30:00",
		Offset:    &offset,
		Status:    "KNOWN_OFFSET",
		Precision: "INSTANT",
	}
	if e := c.Validate(); e != nil || c.UTC != "2026-11-01T06:30:00Z" {
		t.Fatal(c, e)
	}
}

func TestPatchNullDiffersFromOmission(t *testing.T) {
	in := Input{Title: "original", Location: &Location{Lon: 1, Lat: 2, Source: "MANUAL"}}
	var p Patch
	if e := json.Unmarshal([]byte(`{"body_markdown":"new"}`), &p); e != nil {
		t.Fatal(e)
	}
	if e := p.Apply(&in); e != nil || in.Location == nil {
		t.Fatal("omitted location removed", e)
	}
	p = Patch{}
	if e := json.Unmarshal([]byte(`{"location":null}`), &p); e != nil {
		t.Fatal(e)
	}
	if e := p.Apply(&in); e != nil || in.Location != nil {
		t.Fatal("explicit removal ignored", e)
	}
}
