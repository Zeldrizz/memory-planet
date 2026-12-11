package events

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

func fixture() Envelope {
	return Envelope{
		ID:               uuid.NewString(),
		Type:             "memories.memory.changed.v1",
		SchemaVersion:    1,
		Producer:         "memories",
		AggregateType:    "memory",
		AggregateID:      uuid.NewString(),
		AggregateVersion: 1,
		Generation:       1,
		OwnerID:          uuid.NewString(),
		RecoveryEpoch:    uuid.NewString(),
		OccurredAt:       time.Now(),
		Data:             json.RawMessage(`{"z":1e3,"a":{"z":2,"a":1}}`),
	}
}

func TestCanonicalRetry(t *testing.T) {
	event := fixture()
	before, err := event.Encode()
	if err != nil {
		t.Fatal(err)
	}
	event.Data = json.RawMessage(` { "a": {"a":1,"z":2}, "z": 1e3 } `)
	event.OccurredAt = event.OccurredAt.In(time.FixedZone("test", 3600))
	after, err := event.Encode()
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("retry encoding changed: %v", err)
	}
	var decoded Envelope
	if err := json.Unmarshal(before, &decoded); err != nil {
		t.Fatal(err)
	}
	again, err := decoded.Encode()
	if err != nil || !bytes.Equal(before, again) {
		t.Fatalf("wire roundtrip changed: %v", err)
	}
}

func TestEnvelopeRejectsInvalidRoutingAndPayload(t *testing.T) {
	for _, mutate := range []func(*Envelope){
		func(e *Envelope) { e.ID = "../../escape" }, func(e *Envelope) { e.Type = "identity.memory.changed.v1" },
		func(e *Envelope) { e.Data = json.RawMessage(`null`) }, func(e *Envelope) { e.Data = json.RawMessage(`[]`) },
		func(e *Envelope) { e.Data = json.RawMessage(` `) }, func(e *Envelope) { e.CorrelationID = "token\nsecret" },
		func(e *Envelope) { e.Generation = 0 }, func(e *Envelope) { e.OwnerID = uuid.Nil.String() },
	} {
		event := fixture()
		mutate(&event)
		if _, err := event.Encode(); err == nil {
			t.Fatal("invalid envelope accepted")
		}
	}
}
