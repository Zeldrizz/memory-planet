package format

// This is the v1 archive envelope and capacity estimate. Media owns final
// admission and codec decisions, and revalidates imported bytes independently.
import (
	"mime"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"memoryplanet/platform/fault"
)

type fileFields struct {
	Filename string `json:"filename"`
	Bytes    int64  `json:"expected_bytes"`
	Mime     string `json:"declared_mime"`
	SHA256   string `json:"expected_sha256"`
}

func (in *fileFields) Validate(max int64) error {
	in.Filename = strings.TrimSpace(in.Filename)
	if in.Bytes < 1 || in.Bytes > max {
		return fault.New("payload_too_large")
	}
	if !utf8.ValidString(in.Filename) || utf8.RuneCountInString(in.Filename) > 255 || in.Filename == "" ||
		strings.ContainsAny(in.Filename, "/\\\x00\r\n") {
		return fault.Invalid("filename", "Недопустимое имя файла.")
	}
	if in.Mime == "" {
		in.Mime = "application/octet-stream"
	}
	parsed, _, e := mime.ParseMediaType(in.Mime)
	if e != nil {
		return fault.New("invalid_request")
	}
	in.Mime = parsed
	if in.SHA256 != "" && !validHash(in.SHA256) {
		return fault.New("invalid_request")
	}
	return nil
}

func validHash(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}

func (in fileFields) Kind() string {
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

func (in fileFields) Reservation() int64 {
	if in.Kind() == "ATTACHMENT" {
		return in.Bytes
	}
	if in.Kind() == "IMAGE" {
		return in.Bytes + 16<<20
	}
	return in.Bytes + min(in.Bytes*2+32<<20, 2<<30)
}
