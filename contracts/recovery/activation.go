package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"memoryplanet/contracts/discovery"
)

// ActivationPlan binds every final owner vote to the same reconciled data and
// newly provisioned broker. It contains no credentials or private content.
type ActivationPlan struct {
	Stamp       Stamp             `json:"stamp"`
	Storage     StorageTarget     `json:"storage"`
	Archives    ArchiveGraph      `json:"archives"`
	Accounts    AccountProof      `json:"accounts"`
	Attachments AttachmentGraph   `json:"attachments"`
	Economy     EconomyProof      `json:"economy"`
	Projection  ProjectionProof   `json:"projection"`
	Events      BrokerPlan        `json:"events"`
	Broker      BrokerReceipt     `json:"broker"`
	Layout      *ActivationLayout `json:"layout,omitempty"`
}

func (p ActivationPlan) Digest() (string, error) {
	eventHash, err := p.Events.Digest()
	if err != nil {
		return "", err
	}
	if !p.Storage.Valid() || p.Storage.RestoreID != p.Stamp.RestoreID ||
		!p.Stamp.Valid() || p.Events.Stamp != p.Stamp || p.Broker.Stamp != p.Stamp ||
		p.Broker.CheckpointsSHA256 != eventHash || p.Broker.Stream == "" || p.Broker.Consumer == "" ||
		p.Broker.StreamCreatedAt.IsZero() || p.Broker.ConsumerCreatedAt.IsZero() {
		return "", errors.New("incomplete restore activation plan")
	}
	if p.Layout == nil {
		if p.Events.Sharded || !p.Archives.Valid() || !p.Accounts.Valid() || !p.Attachments.Valid() ||
			!p.Economy.Valid() || !p.Projection.Valid() ||
			p.Archives.Stamp != p.Stamp || p.Accounts.Stamp != p.Stamp || p.Attachments.Stamp != p.Stamp ||
			p.Economy.Stamp != p.Stamp || p.Projection.Stamp != p.Stamp {
			return "", errors.New("incomplete restore activation proofs")
		}
	} else {
		if !p.Layout.Successor.ValidSuccessor(p.Storage, p.Stamp.Epoch) || p.Archives != (ArchiveGraph{}) || p.Accounts != (AccountProof{}) ||
			p.Attachments != (AttachmentGraph{}) || p.Economy != (EconomyProof{}) || p.Projection != (ProjectionProof{}) {
			return "", errors.New("sharded activation requires scoped proofs and the warm replica")
		}
		if err := p.Layout.validate(p.Stamp, p.Events); err != nil {
			return "", err
		}
	}
	// Historical single-consumer receipts retain their original digest. A
	// partially populated extension is never a valid current or legacy plan.
	if !p.Broker.Consumers.IsZero() {
		if err := p.Broker.ValidateCurrent(); err != nil {
			return "", err
		}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

type ActivationReceipt struct {
	Stamp      Stamp  `json:"stamp"`
	Owner      string `json:"owner"`
	Shard      string `json:"shard,omitempty"`
	PlanSHA256 string `json:"plan_sha256"`
	DatabaseID string `json:"database_id"`
	// DatabaseName is reported by a fresh read-only confirmation. It is not
	// part of the persisted prepare, release or enable agreement.
	DatabaseName string `json:"database_name,omitempty"`
	DatabaseHost string `json:"database_host,omitempty"`
	Stage        string `json:"stage"`
}

type ActivationCommand struct {
	Action   string                       `json:"action"`
	Plan     ActivationPlan               `json:"plan"`
	Receipts map[string]ActivationReceipt `json:"receipts,omitempty"`
}

type ActivationReply struct {
	Receipt ActivationReceipt `json:"receipt"`
	// A database grant never starts runtime processes or opens the web boundary.
	ApplicationOpened bool `json:"application_opened"`
}

func (p ActivationPlan) CheckReceipts(receipts map[string]ActivationReceipt, stage string) error {
	digest, err := p.Digest()
	if err != nil {
		return err
	}
	if p.Layout != nil {
		if len(receipts) != len(p.Layout.Primaries) {
			return errors.New("all physical primary receipts required")
		}
		for key, primary := range p.Layout.Primaries {
			r, ok := receipts[key]
			if !ok || r.Owner != primary.Owner || r.Shard != primary.Shard || r.Stamp != p.Stamp ||
				r.PlanSHA256 != digest || r.Stage != stage || r.DatabaseID != primary.DestinationID(p.Stamp.RestoreID) {
				return errors.New("restore activation primary agreement mismatch")
			}
		}
		return nil
	}
	if len(receipts) != 5 {
		return errors.New("all five owner receipts required")
	}
	ids := map[string]bool{}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		r, ok := receipts[owner]
		if !ok || r.Owner != owner || r.Shard != "" || r.Stamp != p.Stamp || r.PlanSHA256 != digest || r.Stage != stage ||
			!discovery.ValidID(r.DatabaseID) ||
			ids[r.DatabaseID] {
			return errors.New("restore activation owner agreement mismatch")
		}
		ids[r.DatabaseID] = true
	}
	return nil
}
