package attachments

// ReadyRequest is a service-only read after a file_ready notification. Its
// caller already owns the corresponding logical slot; no user token is carried.
type ReadyRequest struct {
	OwnerID       string `json:"owner_id"`
	MemoryID      string `json:"memory_id"`
	Generation    int64  `json:"generation"`
	RecoveryEpoch string `json:"recovery_epoch"`
}

type ReadyDescriptor struct {
	Descriptor
	DisplayName string `json:"display_name"`
	Kind        string `json:"kind"`
}

type ReadyAsset struct {
	AssetID    string          `json:"asset_id"`
	Generation int64           `json:"generation"`
	Revision   int64           `json:"revision"`
	Descriptor ReadyDescriptor `json:"descriptor"`
}
