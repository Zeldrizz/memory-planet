package processing

import (
	"strings"
	"time"

	"memoryplanet/contracts/archives"
	"memoryplanet/media/internal/blob"
	"memoryplanet/platform/fault"
)

func ValidHash(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}

type Upload struct {
	Archive          *archives.Workflow `json:"-"`
	ID               string             `json:"upload_id"`
	Purpose          string             `json:"purpose"`
	ImportID         string             `json:"import_id,omitempty"`
	AssetID          string             `json:"asset_id"`
	MemoryID         string             `json:"memory_id"`
	OwnerID          string             `json:"-"`
	BlobID           string             `json:"-"`
	Key              string             `json:"-"`
	StorageID        string             `json:"-"`
	State            string             `json:"state"`
	Bytes            int64              `json:"expected_bytes"`
	SHA256           string             `json:"expected_sha256,omitempty"`
	Reservation      int64              `json:"reservation_bytes"`
	PartSize         int64              `json:"part_size"`
	PartCount        int                `json:"part_count"`
	ExpiresAt        time.Time          `json:"expires_at"`
	Generation       int64              `json:"-"`
	MemoryGeneration int64              `json:"-"`
	Kind             string             `json:"kind"`
	Filename         string             `json:"filename"`
	Parts            []blob.Part        `json:"parts"`
}

type Completion struct {
	IdempotencyKey string      `json:"-"`
	Parts          []blob.Part `json:"parts"`
	SHA256         string      `json:"expected_sha256"`
}

func (u Upload) ValidatePart(p blob.Part) error {
	if p.Number < 1 || int(p.Number) > u.PartCount || !ValidHash(p.SHA256) {
		return fault.New("invalid_request")
	}
	expected := u.PartSize
	if int(p.Number) == u.PartCount {
		expected = u.Bytes - int64(u.PartCount-1)*u.PartSize
	}
	if expected != p.Bytes {
		return fault.New("invalid_request")
	}
	return nil
}

type Asset struct {
	ID, OwnerID, MemoryID, BlobID, Key, Kind, Filename, State, SHA256 string
	Bytes, Generation, MemoryGeneration, OwnerGeneration, Reservation int64
	UploadID                                                          string
}

type Variant struct {
	ID, BlobID, Key, Role, Mime, SHA256, Path string
	Bytes                                     int64
	Width, Height                             int
	DurationMS                                int64
	Sanitized                                 bool
}

type Content struct {
	Key, Filename, Mime, SHA256 string
	Bytes                       int64
	Attachment                  bool
}
