package memory

import (
	"testing"

	"memoryplanet/platform/fault"
)

func TestMetadataAcceptancePreservesUnknownTimezoneAndRequiresRequestedFields(t *testing.T) {
	data := []byte(
		`{"capture_time":{"local":"2020-02-29T12:30:00","timezone_status":"UNKNOWN","precision":"INSTANT","source":"EXIF_ACCEPTED"},"location":{"lon":69.24,"lat":41.3,"source":"EXIF_ACCEPTED"}}`,
	)
	patch, err := MetadataPatch(data, false, true)
	if err != nil || patch.Location.Set || !patch.Capture.Set || patch.Capture.Value.Status != "UNKNOWN" ||
		patch.Capture.Value.UTC != "" {
		t.Fatal("EXIF time reinterpreted or unaccepted field used", patch, err)
	}
	if _, err = MetadataPatch([]byte(`{}`), true, false); fault.Code(err) != "state_conflict" {
		t.Fatal("absent location accepted", err)
	}
	in := Input{}
	if err = patch.Apply(&in); err != nil {
		t.Fatal(err)
	}
}
