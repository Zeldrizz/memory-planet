package uploads

import (
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"testing"
)

func TestUploadSizePolicy(t *testing.T) {
	for _, test := range []struct {
		name           string
		bytes, maximum int64
		allowed        bool
	}{
		{"photo beyond former VPS cap", 65 << 20, 0, true},
		{"large original beyond former default", 3 << 30, 0, true},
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
