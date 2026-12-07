package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

type BrokerPlan struct {
	Stamp       Stamp                      `json:"stamp"`
	Checkpoints map[string]EventCheckpoint `json:"checkpoints"`
}

func (p BrokerPlan) Digest() (string, error) {
	if !p.Stamp.Valid() || len(p.Checkpoints) != 5 {
		return "", errors.New("invalid broker recovery plan")
	}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		c, ok := p.Checkpoints[owner]
		if !ok || !c.Valid() || c.Quarantined != 0 {
			return "", errors.New("invalid owner event checkpoint")
		}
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
}
