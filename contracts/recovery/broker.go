package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	events "memoryplanet/contracts/events"
)

type BrokerPlan struct {
	Stamp       Stamp                      `json:"stamp"`
	Checkpoints map[string]EventCheckpoint `json:"checkpoints"`
	Sharded     bool                       `json:"sharded,omitempty"`
}

func (p BrokerPlan) Digest() (string, error) {
	if !p.Stamp.Valid() || len(p.Checkpoints) < 5 || len(p.Checkpoints) > 5*ActivationBuckets {
		return "", errors.New("invalid broker recovery plan")
	}
	owners := make(map[string]bool, 5)
	for key, checkpoint := range p.Checkpoints {
		owner, valid := key, activationOwner(key)
		if p.Sharded {
			owner, valid = physicalCheckpoint(key)
		}
		if !valid || !checkpoint.Valid() || checkpoint.Quarantined != 0 {
			return "", errors.New("invalid owner event checkpoint")
		}
		owners[owner] = true
	}
	if len(owners) != 5 {
		return "", errors.New("broker recovery owner missing")
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

type BrokerReceipt struct {
	Stamp             Stamp     `json:"stamp"`
	CheckpointsSHA256 string    `json:"checkpoints_sha256"`
	Stream            string    `json:"stream"`
	StreamCreatedAt   time.Time `json:"stream_created_at"`
	Consumer          string    `json:"consumer"`
	ConsumerCreatedAt time.Time `json:"consumer_created_at"`
	// Omit an entirely empty extension to preserve historical v1 JSON bytes
	// and activation hashes. New activations require the complete extension.
	Consumers BrokerConsumerSet `json:"consumers,omitzero"`
}

type BrokerConsumer struct {
	Name      string    `json:"name"`
	Subject   string    `json:"subject"`
	CreatedAt time.Time `json:"created_at"`
}

type BrokerConsumerSet struct {
	Discovery BrokerConsumer `json:"discovery"`
	Memories  BrokerConsumer `json:"memories"`
	Media     BrokerConsumer `json:"media"`
}

func (s BrokerConsumerSet) IsZero() bool { return s == BrokerConsumerSet{} }
func (s BrokerConsumerSet) Ordered() [3]BrokerConsumer {
	return [3]BrokerConsumer{s.Discovery, s.Memories, s.Media}
}

// ValidateCurrent is an activation gate, separate from historical plan hashing.
// A legacy receipt can identify a finished operation but cannot open a new one.
func (b BrokerReceipt) ValidateCurrent() error {
	if !b.Stamp.Valid() || len(b.CheckpointsSHA256) != 64 || strings.Trim(b.CheckpointsSHA256, "0123456789abcdef") != "" ||
		b.Stream != "MP_DOMAIN_"+strings.ReplaceAll(b.Stamp.Epoch, "-", "_") ||
		b.Consumer != events.DiscoveryConsumerName || b.StreamCreatedAt.IsZero() || b.ConsumerCreatedAt.IsZero() ||
		b.Consumers.Discovery.Name != b.Consumer || !b.Consumers.Discovery.CreatedAt.Equal(b.ConsumerCreatedAt) {
		return errors.New("complete broker recovery receipt required")
	}
	actual := b.Consumers.Ordered()
	for i, expected := range events.ApplicationSubscriptions() {
		item := actual[i]
		if item.Name != expected.Name || item.Subject != expected.Subject(b.Stamp.Epoch) ||
			item.CreatedAt.IsZero() {
			return errors.New("broker recovery subscription differs from application topology")
		}
	}
	return nil
}
