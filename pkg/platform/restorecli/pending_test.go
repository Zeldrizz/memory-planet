package restorecli

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/testkit"
)

func TestPendingPrivacyBindsAllPersistedFields(t *testing.T) {
	owner := uuid.NewString()
	event := testkit.PrivacyEvent(
		t,
		owner,
		"memories",
		"MEMORY_PRIVATE",
		map[string]any{"memory_id": uuid.NewString(), "clear_location": true},
	)
	var envelope wire.Envelope
	if err := json.Unmarshal(event.RawEnvelope, &envelope); err != nil {
		t.Fatal(err)
	}
	keys := securetoken.Keyring{
		Current: "test-only",
		Keys:    map[string][]byte{"test-only": bytes.Repeat([]byte{0x41}, 32)},
	}
	valid := PendingIntent{
		ID:            event.Intent.ID,
		OwnerID:       owner,
		Action:        event.Intent.Action,
		PayloadDigest: envelope.Digest,
		EnvelopeHash:  event.Receipt.Reference,
		Envelope:      event.RawEnvelope,
		Targets:       event.Intent.Targets,
	}
	if err := valid.validate("memories", keys); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*PendingIntent){
		"owner":   func(p *PendingIntent) { p.OwnerID = uuid.NewString() },
		"id":      func(p *PendingIntent) { p.ID = uuid.NewString() },
		"action":  func(p *PendingIntent) { p.Action = "MEMORY_PURGE" },
		"target":  func(p *PendingIntent) { p.Targets = json.RawMessage(`{}`) },
		"payload": func(p *PendingIntent) { p.PayloadDigest = "wrong" },
		"hash":    func(p *PendingIntent) { p.EnvelopeHash = "wrong" },
		"noncanonical": func(p *PendingIntent) {
			p.Envelope = append([]byte(" "), p.Envelope...)
			p.EnvelopeHash = wire.HexHash(p.Envelope)
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			p := valid
			change(&p)
			if p.validate("memories", keys) == nil {
				t.Fatal("invalid envelope accepted")
			}
		})
	}
	if valid.validate("identity", keys) == nil {
		t.Fatal("foreign producer accepted")
	}
	keys.Keys["test-only"] = make([]byte, 32)
	if valid.validate("memories", keys) == nil {
		t.Fatal("wrong key accepted")
	}
}
