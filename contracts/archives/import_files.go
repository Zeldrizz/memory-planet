package archives

// ImportFileInput describes a file before Memories assigns destination IDs.
// Media independently computes its ordinary quota cost and codec overhead.
type ImportFileInput struct {
	Key      string `json:"key"`
	Filename string `json:"filename"`
	Bytes    int64  `json:"expected_bytes"`
	MIME     string `json:"declared_mime"`
	SHA256   string `json:"expected_sha256"`
}
type ImportBudgetRequest struct {
	Workflow
	ItemKey string            `json:"item_key"`
	Files   []ImportFileInput `json:"files"`
}
type ImportBudgetReceipt struct {
	Workflow
	ItemKey   string `json:"item_key"`
	Bytes     int64  `json:"bytes"`
	Remaining int64  `json:"remaining"`
	Closed    bool   `json:"closed"`
}

// ImportFileRef is attached only to a durable Memories upload preparation.
// It transfers one already admitted Media budget to the ordinary upload ledger.
type ImportFileRef struct {
	Workflow
	ItemKey string `json:"item_key"`
	FileKey string `json:"file_key"`
}

type ImportFileRequest struct {
	ImportFileRef
	File        ImportFileInput `json:"file"`
	DisplayName string          `json:"display_name"`
	Caption     string          `json:"caption"`
}
