package identity

// DeleteCommand identifies a persistent restrictive workflow, not a user token.
// A participant accepts it only from identity and validates current owner state.
type DeleteCommand struct {
	WorkflowID    string `json:"workflow_id"`
	OwnerID       string `json:"owner_id"`
	Generation    int64  `json:"generation"`
	RecoveryEpoch string `json:"recovery_epoch"`
}

type DeleteReceipt struct {
	WorkflowID    string `json:"workflow_id"`
	OwnerID       string `json:"owner_id"`
	Generation    int64  `json:"generation"`
	RecoveryEpoch string `json:"recovery_epoch"`
	Participant   string `json:"participant"`
	Fenced        bool   `json:"fenced"`
	Complete      bool   `json:"complete"`
}

// DeleteProof is fetched directly from Identity over mTLS, never supplied by a
// browser. Its reference binds the exact independently persisted journal record.
// Participants may fence immediately; physical deletion requires this proof.
type DeleteProof struct {
	Command          DeleteCommand `json:"command"`
	JournalReference string        `json:"journal_reference"`
}
