package privacysink

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/securetoken"
)

func TestProducerScopedReadKeysAndLegacyRead(t *testing.T) {
	first := securetoken.Keyring{Current: "v1", Keys: map[string][]byte{"v1": bytes.Repeat([]byte{1}, 32)}}
	second := securetoken.Keyring{Current: "v1", Keys: map[string][]byte{"v1": bytes.Repeat([]byte{2}, 32)}}
	rings := map[string]securetoken.Keyring{"identity": first, "memories": second, "": first}
	path := filepath.Join(t.TempDir(), "keys.json")
	source, _ := json.Marshal(rings)
	if err := os.WriteFile(path, source, 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadReadKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	intent := wire.Intent{
		ID:         uuid.NewString(),
		OwnerID:    uuid.NewString(),
		Producer:   "memories",
		Generation: 1,
		Action:     "PERSON_BLOCK",
		Targets:    json.RawMessage(`{"peer_id":"` + uuid.NewString() + `"}`),
		CreatedAt:  time.Now(),
	}
	envelope, err := Encrypt(second, intent)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := envelope.Encode()
	receipt := wire.Receipt{ID: intent.ID, Reference: wire.HexHash(raw)}
	server := httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(raw) }),
	)
	defer server.Close()
	client := Client{Endpoint: server.URL, HTTP: server.Client()}
	if _, err := client.ReadVerifiedByProducer(context.Background(), receipt, loaded); err != nil {
		t.Fatal(err)
	}
	if _, err := client.ReadVerifiedByProducer(
		context.Background(),
		receipt,
		map[string]securetoken.Keyring{"memories": first},
	); err == nil {
		t.Fatal("same key ID from another owner accepted")
	}
	intent.Producer = ""
	intent.Generation = 0
	plaintext, _ := json.Marshal(intent)
	envelope = wire.Envelope{ID: intent.ID, KeyID: first.Current, Digest: wire.HexHash(plaintext)}
	envelope.Ciphertext, err = first.Seal(plaintext, envelope.EncryptionPurpose())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = envelope.Encode()
	receipt.Reference = wire.HexHash(raw)
	legacy, err := client.ReadVerifiedByProducer(context.Background(), receipt, loaded)
	if err != nil || legacy.SchemaVersion != 0 || legacy.Intent.OwnerID != intent.OwnerID {
		t.Fatal("legacy encrypted receipt failed", err)
	}
	if _, err = legacy.Intent.Restriction(0); err != nil {
		t.Fatal(err)
	}
	if err = os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = LoadReadKeys(path); err == nil {
		t.Fatal("world-readable journal keys accepted")
	}
}
