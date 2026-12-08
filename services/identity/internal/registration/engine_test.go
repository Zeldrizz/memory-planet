package registration

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"memoryplanet/identity/internal/identity"
	security "memoryplanet/platform/securetoken"
)

type captureRepository struct {
	Repository
	work  Work
	calls int
}

func (r *captureRepository) Start(_ context.Context, w Work) error { r.work = w; r.calls++; return nil }

func testEngine(t *testing.T) (Engine, *captureRepository, Payload) {
	t.Helper()
	keys := security.Keyring{Current: "new", Keys: map[string][]byte{"new": bytes.Repeat([]byte{9}, 32), "old": bytes.Repeat([]byte{4}, 32)}}
	repo := &captureRepository{}
	engine := Engine{Repository: repo, Keys: keys, Epoch: "4adb570e-7367-4ea6-96d2-8b5a2e3a328d"}
	payload := Payload{Owner: "123e4567-e89b-12d3-a456-426614174000", Registration: identity.Registration{Email: "registration@example.test", Handle: "registration", DisplayName: "Registration", Locale: "ru"},
		PasswordHash: "$argon2id$synthetic-unit-fixture", Challenge: identity.EmailChallenge{TokenHash: bytes.Repeat([]byte{2}, 32), EncryptedMail: bytes.Repeat([]byte{3}, 64), KeyID: "mail", Purpose: identity.VerifyPurpose, ExpiresAt: time.Now().Add(time.Hour)}}
	return engine, repo, payload
}

func TestEncryptedRegistrationBindingAndDecision(t *testing.T) {
	engine, repo, payload := testEngine(t)
	if err := engine.Start(t.Context(), payload); err != nil {
		t.Fatal(err)
	}
	work := repo.work
	if bytes.Contains(work.Payload, []byte(payload.Registration.Email)) || bytes.Contains(work.Payload, []byte(payload.PasswordHash)) {
		t.Fatal("sensitive registration payload stored in plaintext")
	}
	decoded, err := engine.Decode(work)
	if err != nil || decoded.Owner != payload.Owner || decoded.Registration.ID != payload.Owner || decoded.PasswordHash != payload.PasswordHash {
		t.Fatal("registration payload binding", err)
	}
	if _, err := engine.proof(work); !errors.Is(err, ErrDecision) {
		t.Fatal("uncommitted decision authorized")
	}
	work.Decision = Commit
	proof, err := engine.proof(work)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Verify(work, proof); err != nil {
		t.Fatal(err)
	}
	changed := proof
	changed.Decision = Abort
	if err := engine.Verify(work, changed); err == nil {
		t.Fatal("decision substitution accepted")
	}
	changed = proof
	changed.Binding.Hash = strings.Repeat("a", 64)
	if err := engine.Verify(work, changed); err == nil {
		t.Fatal("payload substitution accepted")
	}
	changed = proof
	changed.Binding.HandleBucket = (changed.Binding.HandleBucket + 1) % 4096
	if err := engine.Verify(work, changed); err == nil {
		t.Fatal("participant bucket substitution accepted")
	}
	corrupt := work
	corrupt.Payload = append([]byte(nil), work.Payload...)
	corrupt.Payload[0] ^= 1
	if _, err := engine.Decode(corrupt); err == nil {
		t.Fatal("corrupt ciphertext accepted")
	}
	foreign := engine
	foreign.Epoch = "813a51af-e442-47e1-a760-cb81142e2363"
	if _, err := foreign.Decode(work); err == nil {
		t.Fatal("foreign recovery epoch accepted")
	}
	old := engine
	old.Keys.Current = "old"
	oldProof, err := old.proof(work)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Verify(work, oldProof); err != nil {
		t.Fatal("retained decision key rejected", err)
	}
}

func TestRegistrationRejectsRawPasswordBeforePersistence(t *testing.T) {
	engine, repo, payload := testEngine(t)
	payload.Registration.Password = "raw password must not be queued"
	if err := engine.Start(t.Context(), payload); err == nil || repo.calls != 0 {
		t.Fatal("plaintext password persisted")
	}
}
