package memory

import (
	"encoding/json"

	"memoryplanet/platform/fault"
)

// Metadata becomes user-visible memory data only after explicit acceptance.
// An EXIF wall clock without an offset remains timezone UNKNOWN.
func MetadataPatch(data json.RawMessage, location, capture bool) (Patch, error) {
	var patch Patch
	var proposed struct {
		Location *Location    `json:"location"`
		Capture  *CaptureTime `json:"capture_time"`
	}
	if err := json.Unmarshal(data, &proposed); err != nil {
		return patch, err
	}
	if location {
		if proposed.Location == nil {
			return patch, fault.New("state_conflict")
		}
		patch.Location = Optional[Location]{Set: true, Value: proposed.Location}
	}
	if capture {
		if proposed.Capture == nil {
			return patch, fault.New("state_conflict")
		}
		patch.Capture = Optional[CaptureTime]{Set: true, Value: proposed.Capture}
	}
	return patch, nil
}
