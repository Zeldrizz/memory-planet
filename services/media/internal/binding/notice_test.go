package binding

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	attachments "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/events"
)

func bindingFixture(t *testing.T) wire.Envelope {
	t.Helper()
	asset := uuid.NewString()
	data, err := json.Marshal(attachments.Binding{AssetID: asset, MemoryID: uuid.NewString(), Revision: 3})
	if err != nil {
		t.Fatal(err)
	}
	return wire.Envelope{ID: uuid.NewString(), Type: "memories.attachment.bound.v1", Producer: "memories",
		AggregateType: "attachment", AggregateID: asset, AggregateVersion: 3, Generation: 1,
		OwnerID: uuid.NewString(), RecoveryEpoch: uuid.NewString(), SchemaVersion: 1, OccurredAt: time.Now(), Data: data}
}

func TestBindingNotificationAllowsOnlyScopedIdentifiers(t *testing.T) {
	event := bindingFixture(t)
	expected, err := FromEvent(event)
	if err != nil || expected.Revision != 3 {
		t.Fatal(expected, err)
	}
	optional := event
	raw, err := json.Marshal(map[string]string{"asset_id": event.AggregateID, "memory_id": expected.MemoryID})
	if err != nil {
		t.Fatal(err)
	}
	optional.Data = raw
	if got, err := FromEvent(optional); err != nil || got != expected {
		t.Fatal("optional payload revision lost the envelope revision", got, err)
	}
	cases := map[string]func(*wire.Envelope){
		"wrong-producer":    func(e *wire.Envelope) { e.Producer = "media" },
		"wrong-type":        func(e *wire.Envelope) { e.Type = "memories.owner.changed.v1" },
		"wrong-aggregate":   func(e *wire.Envelope) { e.AggregateType = "owner" },
		"missing-epoch":     func(e *wire.Envelope) { e.RecoveryEpoch = "" },
		"mismatching-asset": func(e *wire.Envelope) { e.AggregateID = uuid.NewString() },
		"private-data": func(e *wire.Envelope) {
			e.Data = json.RawMessage(`{"asset_id":"` + e.AggregateID + `","memory_id":"` + expected.MemoryID + `","filename":"private.png"}`)
		},
		"missing-memory":       func(e *wire.Envelope) { e.Data = json.RawMessage(`{"asset_id":"` + e.AggregateID + `"}`) },
		"mismatching-revision": func(e *wire.Envelope) { e.AggregateVersion++ },
		"null-revision": func(e *wire.Envelope) {
			e.Data = json.RawMessage(`{"asset_id":"` + e.AggregateID + `","memory_id":"` + expected.MemoryID + `","revision":null}`)
		},
		"zero-revision": func(e *wire.Envelope) {
			e.Data = json.RawMessage(`{"asset_id":"` + e.AggregateID + `","memory_id":"` + expected.MemoryID + `","revision":0}`)
		},
		"string-revision": func(e *wire.Envelope) {
			e.Data = json.RawMessage(`{"asset_id":"` + e.AggregateID + `","memory_id":"` + expected.MemoryID + `","revision":"3"}`)
		},
		"trailing-values": func(e *wire.Envelope) { e.Data = append(e.Data, []byte(" {}")...) },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			changed := event
			change(&changed)
			if _, err := FromEvent(changed); err == nil {
				t.Fatal("unsupported binding accepted")
			}
		})
	}
}
