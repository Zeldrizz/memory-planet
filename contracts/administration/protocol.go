// Package administration carries account administration metadata. It contains no
// memory contents, object keys, download URLs or impersonation capabilities.
package administration

import "encoding/json"

type Change struct {
	Reason     string `json:"reason"`
	Blocked    bool   `json:"blocked"`
	UseDefault bool   `json:"use_default"`
	LimitBytes int64  `json:"limit_bytes"`
	ApplyToAll bool   `json:"apply_to_all"`
}

type Command struct {
	ActorID         string `json:"actor_id"`
	SessionID       string `json:"session_id"`
	AuthVersion     int64  `json:"auth_version"`
	RouteScope      string `json:"route_scope"`
	IdempotencyKey  string `json:"idempotency_key"`
	RequestHash     []byte `json:"request_hash"`
	Action          string `json:"action"`
	TargetID        string `json:"target_id"`
	ExpectedVersion int64  `json:"expected_version"`
	Change          Change `json:"change"`
}

type Admission struct {
	ID          string          `json:"id"`
	BindingHash []byte          `json:"binding_hash"`
	State       string          `json:"state"`
	Command     Command         `json:"command"`
	Result      json.RawMessage `json:"result,omitempty"`
}

type Receipt struct {
	CommandID          string `json:"command_id"`
	BindingHash        []byte `json:"binding_hash"`
	ErrorCode          string `json:"error_code,omitempty"`
	PreviousLimitBytes *int64 `json:"previous_limit_bytes,omitempty"`
	LimitBytes         *int64 `json:"limit_bytes,omitempty"`
}
