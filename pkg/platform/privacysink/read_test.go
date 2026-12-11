package privacysink

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/securetoken"
)

func TestReadVerifiedRejectsLostReceiptWrongKeyAndMalformedIntent(t *testing.T) {
	keys := securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": make([]byte, 32)}}
	intent := wire.Intent{
		ID:         uuid.NewString(),
		Producer:   "memories",
		OwnerID:    uuid.NewString(),
		Generation: 1,
		Action:     "CATEGORY_PRIVATE",
		Targets:    json.RawMessage(`{}`),
		CreatedAt:  time.Now().UTC(),
	}
	envelope, err := Encrypt(keys, intent)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	receipt := wire.Receipt{ID: intent.ID, Reference: wire.HexHash(raw)}
	server := httptest.NewTLSServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(raw) }),
	)
	defer server.Close()
	client := Client{HTTP: server.Client(), Endpoint: server.URL}
	restored, err := client.ReadVerified(context.Background(), receipt, keys)
	if err != nil || restored.Intent.OwnerID != intent.OwnerID || restored.Receipt != receipt {
		t.Fatal(restored, err)
	}
	wrong := receipt
	wrong.Reference = strings.Repeat("f", 64)
	if _, err = client.ReadVerified(context.Background(), wrong, keys); err == nil {
		t.Fatal("missing acknowledgement accepted")
	}
	if _, err = client.ReadVerified(
		context.Background(),
		receipt,
		securetoken.Keyring{Current: "missing", Keys: map[string][]byte{"missing": make([]byte, 32)}},
	); err == nil {
		t.Fatal("missing historical decryption key accepted")
	}
	malformed := intent
	malformed.OwnerID = "not-an-owner"
	changed, err := Encrypt(keys, malformed)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = changed.Encode()
	if err != nil {
		t.Fatal(err)
	}
	receipt.Reference = wire.HexHash(raw)
	if _, err = client.ReadVerified(context.Background(), receipt, keys); err == nil {
		t.Fatal("authenticated but malformed intent accepted")
	}
}
func TestManifestIntegrityAndDuplicates(t *testing.T) {
	items := []wire.Receipt{{ID: uuid.NewString(), Reference: strings.Repeat("a", 64)}}
	data, _ := json.Marshal(items)
	m := wire.Manifest{Items: items, Count: 1, Digest: wire.HexHash(data)}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	m.Items = append(m.Items, m.Items[0])
	m.Count = 2
	data, _ = json.Marshal(m.Items)
	m.Digest = wire.HexHash(data)
	if err := m.Validate(); err == nil {
		t.Fatal("duplicate immutable event accepted")
	}
}
