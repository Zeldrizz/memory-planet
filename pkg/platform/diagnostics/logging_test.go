package diagnostics

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestLoggerWritesSharedJSONSchema(t *testing.T) {
	var output bytes.Buffer
	logger := NewLogger(&output, "memories")
	logger.Warn(
		"request rejected",
		"status", 400,
		"cause", map[string]string{"kind": "validation"},
	)

	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}

	timestamp, ok := record["timestamp"].(string)
	if !ok {
		t.Fatal("timestamp is missing")
	}
	if _, err := time.Parse(time.RFC3339Nano, timestamp); err != nil {
		t.Fatalf("timestamp must use RFC3339: %q", timestamp)
	}
	if !strings.HasSuffix(timestamp, "Z") {
		t.Fatalf("timestamp must use UTC: %q", timestamp)
	}

	expected := map[string]any{
		"level":        "WARN",
		"message":      "request rejected",
		"service.name": "memories",
		"status":       float64(400),
	}
	for field, value := range expected {
		if record[field] != value {
			t.Errorf("field %q = %v, want %v", field, record[field], value)
		}
	}

	for _, legacyField := range []string{"time", "msg"} {
		if _, ok := record[legacyField]; ok {
			t.Errorf("legacy field %q is present", legacyField)
		}
	}

	if !bytes.HasSuffix(output.Bytes(), []byte("\n")) || bytes.Count(output.Bytes(), []byte("\n")) != 1 {
		t.Fatal("a record must occupy exactly one line")
	}
}
