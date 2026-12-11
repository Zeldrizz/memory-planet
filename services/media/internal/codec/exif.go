package codec

import (
	"strconv"
	"strings"
	"time"
)

// A camera's wall clock remains a wall clock. Only its explicit EXIF offset
// supplies UTC information; neither upload time nor the worker's zone does.
func exifCapture(fields map[string]string) map[string]any {
	raw := fields["exif-ifd2-DateTimeOriginal"]
	if len(raw) < 19 {
		return nil
	}
	local, err := time.Parse("2006:01:02 15:04:05", raw[:19])
	if err != nil {
		return nil
	}
	capture := map[string]any{
		"local":           local.Format("2006-01-02T15:04:05"),
		"timezone_status": "UNKNOWN",
		"precision":       "INSTANT",
		"source":          "EXIF_ACCEPTED",
	}
	// vipsheader appends human-readable type/count annotations after the value.
	parts := strings.Fields(fields["exif-ifd2-OffsetTimeOriginal"])
	if len(parts) == 0 {
		return capture
	}
	offset := parts[0]
	if len(offset) != 6 || (offset[0] != '+' && offset[0] != '-') || offset[3] != ':' || offset == "-00:00" {
		return capture
	}
	for _, i := range []int{1, 2, 4, 5} {
		if offset[i] < '0' || offset[i] > '9' {
			return capture
		}
	}
	hours, _ := strconv.Atoi(offset[1:3])
	minutes, _ := strconv.Atoi(offset[4:6])
	if minutes > 59 || hours > 14 || hours == 14 && minutes != 0 {
		return capture
	}
	total := hours*60 + minutes
	if offset[0] == '-' {
		total = -total
	}
	capture["timezone_status"] = "KNOWN_OFFSET"
	capture["offset_minutes"] = total
	return capture
}
