// Package events defines versioned wire contracts, independent of service domains.
package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

const MaxBytes = 256 << 10

var segment = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// Envelope carries identifiers and revisions. Private content and credentials
// belong in scoped owner APIs, never in the interservice event stream.
type Envelope struct {
	ID               string          `json:"event_id"`
	Type             string          `json:"type"`
	SchemaVersion    int             `json:"schema_version"`
	Producer         string          `json:"producer"`
	AggregateType    string          `json:"aggregate_type"`
	AggregateID      string          `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	Generation       int64           `json:"generation"`
	OwnerID          string          `json:"owner_id"`
	RecoveryEpoch    string          `json:"recovery_epoch"`
	OccurredAt       time.Time       `json:"occurred_at"`
	CorrelationID    string          `json:"correlation_id,omitempty"`
	CausationID      string          `json:"causation_id,omitempty"`
	Data             json.RawMessage `json:"data"`
}

func (e Envelope) Validate() error {
	for _, id := range []string{e.ID, e.AggregateID, e.OwnerID, e.RecoveryEpoch} {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil || parsed.String() != id {
			return errors.New("event requires canonical nonzero UUIDs")
		}
	}
	if !segment.MatchString(e.Producer) || !segment.MatchString(e.AggregateType) {
		return errors.New("invalid event producer or aggregate type")
	}
	parts := strings.Split(e.Type, ".")
	if len(parts) != 4 || parts[0] != e.Producer || parts[1] != e.AggregateType ||
		!segment.MatchString(parts[2]) || parts[3] != "v1" || e.SchemaVersion != 1 {
		return errors.New("unsupported event type or version")
	}
	if e.AggregateVersion < 1 || e.Generation < 1 || e.OccurredAt.IsZero() {
		return errors.New("event revision, generation and timestamp required")
	}
	if len(e.CorrelationID) > 128 || len(e.CausationID) > 128 ||
		strings.ContainsAny(e.CorrelationID+e.CausationID, "\r\n\x00") {
		return errors.New("invalid event correlation")
	}
	if !json.Valid(e.Data) || len(e.Data) > MaxBytes-2048 || len(e.Data) == 0 ||
		bytes.TrimSpace(e.Data)[0] != '{' {
		return errors.New("invalid event payload")
	}
	return nil
}

func (e Envelope) Subject() string {
	return "mp." + e.RecoveryEpoch + "." + e.Type
}

func (e Envelope) Encode() ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	// Canonical key ordering makes retries independent of JSON object ordering.
	// Persist these bytes, not JSONB: JSONB may rewrite numeric representations.
	var payload map[string]any
	decoder := json.NewDecoder(bytes.NewReader(e.Data))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return nil, errors.New("invalid event payload")
	}
	e.Data, _ = json.Marshal(payload)
	e.OccurredAt = e.OccurredAt.UTC()
	b, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxBytes {
		return nil, errors.New("event exceeds message limit")
	}
	return b, nil
}
