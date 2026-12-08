package administration

// RoleCommand is available only to the separately authenticated operator.
// An administrator session cannot grant itself or somebody else this role.
type RoleCommand struct {
	ExpectedVersion int64  `json:"expected_version,omitempty"`
	CommandID       string `json:"command_id"`
	OwnerID         string `json:"owner_id"`
	Action          string `json:"action"`
	Reason          string `json:"reason"`
}

type RoleResult struct {
	UserID  string `json:"user_id"`
	IsAdmin bool   `json:"is_admin"`
}
