package workflow

import (
	"mime"
	"strings"
	"unicode/utf8"

	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func ValidateImportInput(in *uploads.Input) error {
	in.Filename = strings.TrimSpace(in.Filename)
	if in.Bytes < 1 || in.Bytes > 32<<30 {
		return fault.New("payload_too_large")
	}
	if !utf8.ValidString(in.Filename) || in.Filename == "" || utf8.RuneCountInString(in.Filename) > 255 ||
		strings.ContainsAny(in.Filename, "/\\\x00\r\n") {
		return fault.New("invalid_request")
	}
	if in.MIME == "" {
		in.MIME = "application/octet-stream"
	}
	parsed, _, err := mime.ParseMediaType(in.MIME)
	if err != nil {
		return fault.New("invalid_request")
	}
	in.MIME = parsed
	if in.SHA256 != "" && (len(in.SHA256) != 64 || strings.Trim(in.SHA256, "0123456789abcdef") != "") {
		return fault.New("invalid_request")
	}
	return nil
}
