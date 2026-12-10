package attachments

// Binding contains only identifiers and the logical revision. It is not a read
// permission; file access still requires fresh authorization from Memories.
type Binding struct {
	AssetID  string `json:"asset_id"`
	MemoryID string `json:"memory_id"`
	Revision int64  `json:"revision,omitempty"`
}
