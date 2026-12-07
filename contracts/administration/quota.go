package administration

type Quota struct {
	OwnerID        string `json:"owner_id"`
	LimitBytes     int64  `json:"limit_bytes"`
	CommittedBytes int64  `json:"committed_bytes"`
	ReservedBytes  int64  `json:"reserved_bytes"`
	UsesDefault    bool   `json:"uses_default"`
	Version        int64  `json:"quota_version"`
}
type Policy struct {
	DefaultLimitBytes int64 `json:"default_limit_bytes"`
	Version           int64 `json:"version"`
}
type CommandReference struct {
	ID          string `json:"command_id"`
	BindingHash []byte `json:"binding_hash"`
}
