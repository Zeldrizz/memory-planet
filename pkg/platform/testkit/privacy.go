package testkit

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/privacysink"
	"memoryplanet/platform/securetoken"
)

func PrivacyEvent(t *testing.T, owner, producer, action string, targets any) privacysink.Verified {
	t.Helper()
	raw, err := json.Marshal(targets)
	if err != nil {
		t.Fatal(err)
	}
	intent := wire.Intent{ID: uuid.NewString(), OwnerID: owner, Producer: producer, Action: action,
		Generation: 2, Targets: raw, CreatedAt: time.Now().UTC()}
	keys := securetoken.Keyring{
		Current: "test-only",
		Keys:    map[string][]byte{"test-only": bytes.Repeat([]byte{0x41}, 32)},
	}
	envelope, err := privacysink.Encrypt(keys, intent)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return privacysink.Verified{Intent: intent, SchemaVersion: 2, RawEnvelope: raw,
		Receipt: wire.Receipt{ID: intent.ID, Reference: wire.HexHash(raw)}}
}
func PrivacyManifest(t *testing.T, events ...privacysink.Verified) wire.Manifest {
	t.Helper()
	items := make([]wire.Receipt, 0, len(events))
	for _, e := range events {
		items = append(items, e.Receipt)
	}
	raw, err := json.Marshal(items)
	if err != nil {
		t.Fatal(err)
	}
	return wire.Manifest{Items: items, Count: len(items), Digest: wire.HexHash(raw)}
}
