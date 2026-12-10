package workflow

import (
	"strings"
	"testing"

	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func TestNewImportRequiresCompleteSourceDigest(t *testing.T) {
	for _, digest := range []string{"", "invalid", strings.Repeat("A", 64), strings.Repeat("0", 63), strings.Repeat("a", 64)} {
		in := uploads.Input{Filename: " library.zip ", Bytes: 128, MIME: "application/zip", SHA256: digest}
		err := ValidateImportInput(&in)
		if digest == strings.Repeat("a", 64) {
			if err != nil || in.Filename != "library.zip" {
				t.Fatal("valid import", err)
			}
		} else if fault.Code(err) != "invalid_request" {
			t.Fatalf("invalid source digest %q: %v", digest, err)
		}
	}
}
