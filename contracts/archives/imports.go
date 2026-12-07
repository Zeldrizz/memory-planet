package archives

import "encoding/json"

// ImportNode preserves a portable identifier; Memories owns the destination ID.
// Neither source grants nor account/session data are part of this contract.
type ImportNode struct {
	Kind        string `json:"kind"`
	Key         string `json:"key"`
	Name        string `json:"name"`
	Description string `json:"description"`
}
type ImportLibraryRequest struct {
	Workflow
	Nodes []ImportNode `json:"nodes"`
}
type ImportMapping struct {
	Kind string `json:"kind"`
	Key  string `json:"key"`
	ID   string `json:"id"`
}
type ImportLibraryReceipt struct {
	Mappings []ImportMapping `json:"mappings"`
}

type ImportMemoryRequest struct {
	Workflow
	Key string `json:"key"`
	// Content uses the versioned memory input wire shape. Category and
	// destination references are assigned by Memories, never taken from ZIP.
	Content     json.RawMessage `json:"content"`
	Tags        []string        `json:"tags"`
	Collections []string        `json:"collections"`
}
type ImportMemoryReceipt struct {
	Workflow
	Key              string `json:"key"`
	MemoryID         string `json:"memory_id"`
	MemoryGeneration int64  `json:"memory_generation"`
}

// ImportSourceRequest allocates a Media-owned multipart source under an
// already admitted temporary capacity reservation. UploadID is stable.
type ImportSourceRequest struct {
	Workflow
	UploadID string `json:"upload_id"`
	Filename string `json:"filename"`
	Bytes    int64  `json:"expected_bytes"`
	MIME     string `json:"declared_mime"`
	SHA256   string `json:"expected_sha256"`
}
