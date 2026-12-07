package recovery

import "strings"

// EventCheckpoint is the authenticated database cut from recovery-set v2.
// Pending old events are preserved; a rebuilt target never relabels their epoch.
type EventCheckpoint struct {
	Algorithm    string `json:"digest_algorithm"`
	OutboxCount  int64  `json:"outbox_count"`
	OutboxSHA256 string `json:"outbox_digest"`
	InboxCount   int64  `json:"inbox_count"`
	InboxSHA256  string `json:"inbox_digest"`
	Pending      int64  `json:"outbox_pending"`
	Quarantined  int64  `json:"quarantine_count"`
}

func (c EventCheckpoint) Valid() bool {
	hash := func(s string) bool { return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == "" }
	return c.Algorithm == "sha256-lines-v1" && c.OutboxCount >= 0 && c.InboxCount >= 0 && c.Pending >= 0 &&
		c.Pending <= c.OutboxCount &&
		c.Quarantined >= 0 &&
		hash(c.OutboxSHA256) &&
		hash(c.InboxSHA256)
}

type EventRecovery struct {
	Stamp      Stamp           `json:"stamp"`
	Owner      string          `json:"owner"`
	Checkpoint EventCheckpoint `json:"checkpoint"`
}
type EventRecoveryReply struct {
	Broker            *BrokerReceipt `json:"broker,omitempty"`
	Receipt           *EventRecovery `json:"receipt,omitempty"`
	ApplicationOpened bool           `json:"application_opened"`
}

type EventRecoveryCommand struct {
	Recovery EventRecovery  `json:"recovery"`
	Broker   *BrokerReceipt `json:"broker,omitempty"`
	Plan     *BrokerPlan    `json:"plan,omitempty"`
}
