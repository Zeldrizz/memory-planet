package events

import "testing"

func TestRestoreMetadataDoesNotTrustAdditionalApplicationKeys(t *testing.T) {
	expected := map[string]string{"memoryplanet_restore_id": "restore", "memoryplanet_checkpoint": "digest"}
	actual := map[string]string{
		"memoryplanet_restore_id": "restore",
		"memoryplanet_checkpoint": "digest",
		"_nats.ver":               "2.15.0",
		"_nats.level":             "5",
		"_nats.req.level":         "0",
	}
	if !restoreMetadataMatches(actual, expected) {
		t.Fatal("server annotations rejected")
	}
	actual["memoryplanet_checkpoint"] = "other"
	if restoreMetadataMatches(actual, expected) {
		t.Fatal("changed proof accepted")
	}
	actual["memoryplanet_checkpoint"] = "digest"
	actual["unknown"] = "value"
	if restoreMetadataMatches(actual, expected) {
		t.Fatal("unknown metadata accepted")
	}
	delete(actual, "unknown")
	delete(actual, "memoryplanet_restore_id")
	if restoreMetadataMatches(actual, expected) {
		t.Fatal("missing restore accepted")
	}
}
