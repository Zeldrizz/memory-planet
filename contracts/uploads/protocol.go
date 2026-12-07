package uploads

import (
	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
)

type Input struct {
	Filename string `json:"filename"`
	Bytes    int64  `json:"expected_bytes"`
	MIME     string `json:"declared_mime"`
	SHA256   string `json:"expected_sha256"`
}

// Preparation is durably admitted by Memories, then independently validated and
// reserved by Media. Stable IDs bind every retry to one quota reservation.
type Preparation struct {
	Import      *archives.ImportFileRef `json:"import,omitempty"`
	Fence       attachments.Fence       `json:"fence"`
	Input       Input                   `json:"input"`
	Kind        string                  `json:"kind"`
	RequestHash []byte                  `json:"request_hash"`
}
type Prepared struct {
	Fence       attachments.Fence `json:"fence"`
	RequestHash []byte            `json:"request_hash"`
}
