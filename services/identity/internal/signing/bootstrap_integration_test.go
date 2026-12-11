package signing_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"memoryplanet/identity/internal/signing"
)

func TestDeploymentBootstrapSigningKey(t *testing.T) {
	state := os.Getenv("MP_TEST_BOOTSTRAP_DIR")
	if state == "" {
		t.Skip("private deployment bootstrap state was not selected")
	}
	var metadata struct {
		KeyID string `json:"signing_key_id"`
	}
	raw, err := os.ReadFile(filepath.Join(state, "state.json"))
	if err != nil || json.Unmarshal(raw, &metadata) != nil {
		t.Fatal("bootstrap signing metadata unavailable")
	}
	signer, err := signing.Load(filepath.Join(state, "identity-signing.pem"), metadata.KeyID)
	if err != nil {
		t.Fatal("generated PKCS8 key cannot be loaded by Identity", err)
	}
	token, err := signer.Issue("adfc0d35-6c8a-40b3-a994-ce91a4ad7e93", "dc2bde37-3761-470b-ac3d-8c129929dbf0", 1, "web-bff", "memories", "memories.read", 1)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := jwt.Parse(token, func(token *jwt.Token) (any, error) { return signer.PublicKey(), nil }, jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithAudience("memories"))
	if err != nil || !parsed.Valid || parsed.Header["kid"] != metadata.KeyID {
		t.Fatal("generated signing key cannot issue verifiable delegation")
	}
}
