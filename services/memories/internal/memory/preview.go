package memory

const (
	MapBodyBudgetBytes         = 120000
	ClusterPreviewDefaultItems = 16
	ClusterPreviewMaxItems     = 100
)

// PreviewPage is a read projection: no file bytes, editable body, or full media
// descriptors. The continuation visits every eligible cover without OFFSET.
type PreviewPage struct {
	Items      []MapPreview `json:"items"`
	NextCursor string       `json:"next_cursor,omitempty"`
}
