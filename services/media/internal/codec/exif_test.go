package codec

import "testing"

func TestEXIFCapturePreservesKnownOffsetWithoutInventingZone(t *testing.T) {
	for _, test := range []struct {
		raw     string
		minutes int
		known   bool
	}{
		{"+09:00 (9 bytes, ASCII)", 540, true},
		{"-03:30", -210, true},
		{"+00:00", 0, true},
		{"+14:00", 840, true},
		{"-14:00", -840, true},
		{"", 0, false},
		{"-00:00", 0, false},
		{"+14:01", 0, false},
		{"+09:60", 0, false},
		{"+9:00", 0, false},
		{"+0x:00", 0, false},
	} {
		capture := exifCapture(
			map[string]string{
				"exif-ifd2-DateTimeOriginal":   "2026:09:22 20:15:00 (20 bytes, ASCII)",
				"exif-ifd2-OffsetTimeOriginal": test.raw,
			},
		)
		if capture["local"] != "2026-09-22T20:15:00" || capture["timezone"] != nil ||
			(capture["timezone_status"] == "KNOWN_OFFSET") != test.known {
			t.Fatalf("%q: incorrect wall clock or zone: %v", test.raw, capture)
		}
		if test.known && capture["offset_minutes"] != test.minutes ||
			!test.known && capture["offset_minutes"] != nil {
			t.Fatalf("%q: incorrect offset: %v", test.raw, capture)
		}
	}
	for _, raw := range []string{"", "2026:02:31 20:15:00", "0000:00:00 00:00:00", "2026:09:22 25:00:00"} {
		if exifCapture(map[string]string{"exif-ifd2-DateTimeOriginal": raw}) != nil {
			t.Fatal("invalid camera date accepted", raw)
		}
	}
}
