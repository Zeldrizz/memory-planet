package recovery

// ArchiveGraph binds final closure/export/import continuation receipts shared
// by Archives, Memories and Media. It carries hashes, not archive contents.
type ArchiveGraph struct {
	Stamp  Stamp  `json:"stamp"`
	Count  int64  `json:"count"`
	SHA256 string `json:"sha256"`
}

func (p ArchiveGraph) Valid() bool {
	return (EconomyProof{Stamp: p.Stamp, Count: p.Count, SHA256: p.SHA256}).Valid()
}
