package uploads

import (
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"strings"
	"testing"
)

func TestUploadSizePolicy(t *testing.T) {
	for _, test := range []struct {
		name           string
		bytes, maximum int64
		allowed        bool
	}{
		{"large photo", 65 << 20, 0, true},
		{"large original", 3 << 30, 0, true},
		{"last multipart byte", wire.MaxBytes, 0, true},
		{"empty input", 0, 0, false},
		{"negative input", -1, 0, false},
		{"multipart capacity exceeded", wire.MaxBytes + 1, 0, false},
		{"optional policy boundary", 64 << 20, 64 << 20, true},
		{"optional policy exceeded", (64 << 20) + 1, 64 << 20, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := wire.Input{Filename: "camera.mp4", Bytes: test.bytes, MIME: "video/mp4"}
			err := Validate(&input, test.maximum)
			if (err == nil) != test.allowed {
				t.Fatalf("allowed=%v, error=%v", test.allowed, err)
			}
			if err != nil && fault.Code(err) != "payload_too_large" {
				t.Fatal(err)
			}
		})
	}
}

func TestAdmissionRequiresDigestButRetainedPreparationsRemainReadable(t *testing.T) {
	for _, digest := range []string{"", "invalid", strings.Repeat("A", 64), strings.Repeat("0", 63), strings.Repeat("f", 65)} {
		input := wire.Input{Filename: "photo.jpg", Bytes: 128, MIME: "image/jpeg", SHA256: digest}
		if err := ValidateAdmission(&input, 0); fault.Code(err) != "invalid_request" {
			t.Fatalf("invalid admission digest %q: %v", digest, err)
		}
	}
	input := wire.Input{Filename: " photo.jpg ", Bytes: 128, MIME: "image/jpeg; charset=utf-8", SHA256: strings.Repeat("a", 64)}
	if err := ValidateAdmission(&input, 0); err != nil || input.Filename != "photo.jpg" || input.MIME != "image/jpeg" {
		t.Fatal("complete admission", input, err)
	}
	input.SHA256 = ""
	if err := Validate(&input, 0); err != nil {
		t.Fatal("retained preparation no longer readable", err)
	}
}
