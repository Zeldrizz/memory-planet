// Package command contains the wire envelope for idempotent user commands.
package command

// Metadata preserves the browser request binding across service boundaries.
// Actor/session identity is supplied by verified authentication, never this body.
type Metadata struct {
	Scope string `json:"scope"`
	Key   string `json:"key"`
	Hash  []byte `json:"hash"`
}

type Mutation struct {
	ID          string `json:"id"`
	OperationID string `json:"operation_id,omitempty"`
	Status      int    `json:"-"`
}
