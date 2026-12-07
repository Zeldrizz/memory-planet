package uploads

import "time"

// Public preserves the legacy upload response and deliberately has no object
// key, bucket, multipart storage token or private credential field.
type Public struct {
	ID          string    `json:"upload_id"`
	Purpose     string    `json:"purpose"`
	ImportID    string    `json:"import_id,omitempty"`
	AssetID     string    `json:"asset_id"`
	MemoryID    string    `json:"memory_id"`
	State       string    `json:"state"`
	Bytes       int64     `json:"expected_bytes"`
	SHA256      string    `json:"expected_sha256,omitempty"`
	Reservation int64     `json:"reservation_bytes"`
	PartSize    int64     `json:"part_size"`
	PartCount   int       `json:"part_count"`
	ExpiresAt   time.Time `json:"expires_at"`
	Kind        string    `json:"kind"`
	Filename    string    `json:"filename"`
	Parts       []Part    `json:"parts"`
}
type Part struct {
	Number int32  `json:"part_number"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
	ETag   string `json:"etag"`
}
