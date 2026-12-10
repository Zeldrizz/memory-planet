package uploads

import (
	"mime"
	"path/filepath"
	"strings"
	"unicode/utf8"

	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
)

func Validate(in *wire.Input, max int64) error {
	in.Filename = strings.TrimSpace(in.Filename)
	if in.Bytes < 1 || in.Bytes > wire.MaxBytes || (max > 0 && in.Bytes > max) {
		return fault.New("payload_too_large")
	}
	if !utf8.ValidString(in.Filename) || utf8.RuneCountInString(in.Filename) > 255 || in.Filename == "" ||
		strings.ContainsAny(in.Filename, "/\\\x00\r\n") {
		return fault.Invalid("filename", "Недопустимое имя файла.")
	}
	if in.MIME == "" {
		in.MIME = "application/octet-stream"
	}
	parsed, _, e := mime.ParseMediaType(in.MIME)
	if e != nil {
		return fault.New("invalid_request")
	}
	in.MIME = parsed
	if in.SHA256 != "" && !ValidHash(in.SHA256) {
		return fault.New("invalid_request")
	}
	return nil
}

// ValidateAdmission applies the current public contract before creating any
// slot, workflow or quota reservation. Validate also reads older sealed inputs.
func ValidateAdmission(in *wire.Input, max int64) error {
	if err := Validate(in, max); err != nil {
		return err
	}
	if !ValidHash(in.SHA256) {
		return fault.New("invalid_request")
	}
	return nil
}

func ValidHash(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}

func Kind(in wire.Input) string {
	// This controls scheduling only. Decoders verify the actual bytes later.
	ext := strings.ToLower(filepath.Ext(in.Filename))
	switch ext {
	case ".jpg", ".jpeg", ".png", ".webp", ".heic", ".heif", ".avif", ".tif", ".tiff":
		return "IMAGE"
	case ".mp4", ".mov", ".webm", ".mkv":
		return "VIDEO"
	case ".mp3", ".m4a", ".weba", ".wav", ".opus", ".ogg", ".flac":
		return "AUDIO"
	}
	return "ATTACHMENT"
}
