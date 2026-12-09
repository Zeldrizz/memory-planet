package administration

import (
	"bytes"

	"github.com/google/uuid"
)

// QuotaSubmission acknowledges durable responsibility, not necessarily the
// completed change. ACCEPTED requires a persisted command and independent
// recovery in Media. Only COMPLETE carries the actor's committed final receipt.
type QuotaSubmission struct {
	CommandID   string   `json:"command_id"`
	ActorID     string   `json:"actor_id"`
	BindingHash []byte   `json:"binding_hash"`
	State       string   `json:"state"`
	Receipt     *Receipt `json:"receipt,omitempty"`
}

func canonicalQuotaID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

// Valid rejects ambiguous successes and error receipts carrying success data.
// A receipt is always terminal; progress never enters the Identity audit ledger.
func (r Receipt) Valid() bool {
	if !canonicalQuotaID(r.CommandID) || len(r.BindingHash) != 32 {
		return false
	}
	if r.ErrorCode != "" {
		return (r.ErrorCode == "version_conflict" || r.ErrorCode == "resource_not_found" || r.ErrorCode == "state_conflict") &&
			r.PreviousLimitBytes == nil && r.LimitBytes == nil
	}
	return r.PreviousLimitBytes != nil && r.LimitBytes != nil &&
		*r.PreviousLimitBytes >= 0 && *r.PreviousLimitBytes <= 1<<50 && *r.LimitBytes >= 0 && *r.LimitBytes <= 1<<50
}

func (s QuotaSubmission) ValidFor(ref CommandReference) bool {
	if !canonicalQuotaID(ref.ID) || !canonicalQuotaID(ref.ActorID) || len(ref.BindingHash) != 32 ||
		s.CommandID != ref.ID || s.ActorID != ref.ActorID || !bytes.Equal(s.BindingHash, ref.BindingHash) {
		return false
	}
	switch s.State {
	case "ACCEPTED":
		return s.Receipt == nil
	case "COMPLETE":
		return s.Receipt != nil && s.Receipt.Valid() && s.Receipt.CommandID == ref.ID && bytes.Equal(s.Receipt.BindingHash, ref.BindingHash)
	default:
		return false
	}
}

func AcceptedQuota(ref CommandReference) QuotaSubmission {
	return QuotaSubmission{CommandID: ref.ID, ActorID: ref.ActorID, BindingHash: bytes.Clone(ref.BindingHash), State: "ACCEPTED"}
}
func CompletedQuota(ref CommandReference, receipt Receipt) QuotaSubmission {
	out := AcceptedQuota(ref)
	out.State = "COMPLETE"
	receipt.BindingHash = bytes.Clone(receipt.BindingHash)
	if receipt.PreviousLimitBytes != nil {
		value := *receipt.PreviousLimitBytes
		receipt.PreviousLimitBytes = &value
	}
	if receipt.LimitBytes != nil {
		value := *receipt.LimitBytes
		receipt.LimitBytes = &value
	}
	out.Receipt = &receipt
	return out
}
