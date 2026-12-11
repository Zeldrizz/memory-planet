package privacysink

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/securetoken"
)

func TestEnvelopeBindingAndLegacyRead(t *testing.T) {
	keys := securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}}
	intent := wire.Intent{
		ID:         uuid.NewString(),
		Producer:   "identity",
		OwnerID:    uuid.NewString(),
		Generation: 2,
		Action:     "ACCOUNT_DELETE",
		Targets:    json.RawMessage(`{}`),
		CreatedAt:  time.Now().UTC(),
	}
	envelope, err := Encrypt(keys, intent)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Decrypt(keys, envelope)
	if err != nil || restored.OwnerID != intent.OwnerID {
		t.Fatal("round trip", err)
	}
	for _, mutate := range []func(*wire.Envelope){
		func(e *wire.Envelope) { e.Producer = "media" }, func(e *wire.Envelope) { e.ID = uuid.NewString() },
		func(e *wire.Envelope) { e.Digest = wire.HexHash([]byte("other")) },
	} {
		changed := envelope
		mutate(&changed)
		if _, err := Decrypt(keys, changed); err == nil {
			t.Fatal("altered envelope accepted")
		}
	}
	legacy := intent
	legacy.Producer = ""
	legacy.Generation = 0
	raw, _ := json.Marshal(legacy)
	sealed, err := keys.Seal(raw, "memory-planet/privacy/v1")
	if err != nil {
		t.Fatal(err)
	}
	old := wire.Envelope{ID: legacy.ID, KeyID: keys.Current, Digest: wire.HexHash(raw), Ciphertext: sealed}
	if out, err := Decrypt(keys, old); err != nil || out.ID != legacy.ID {
		t.Fatal("legacy record cannot be replayed", err)
	}
}
