package identity

// ProvisionCommand is retried under a stable workflow ID. Recipients must check
// the current account generation before accepting or completing provisioning.
type ProvisionCommand struct {
	WorkflowID    string `json:"workflow_id"`
	OwnerID       string `json:"owner_id"`
	Generation    int64  `json:"generation"`
	RecoveryEpoch string `json:"recovery_epoch"`
}

type AccountStatus struct {
	Handle      string `json:"handle"`
	DisplayName string `json:"display_name"`
	Avatar      string `json:"avatar"`
	IsAdmin     bool   `json:"is_admin"`
	Version     int64  `json:"version"`
	ID          string `json:"id"`
	State       string `json:"state"`
	Generation  int64  `json:"generation"`
	AuthVersion int64  `json:"auth_version"`
	Blocked     bool   `json:"blocked"`
	Provisioned bool   `json:"provisioned"`
}

type SessionStatus struct {
	UserID      string `json:"user_id"`
	SessionID   string `json:"session_id"`
	AuthVersion int64  `json:"auth_version"`
}
