package postgres

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

func TestJournalDeliveryRequiresTheExactCanonicalMediaEnvelope(t *testing.T) {
	envelope := wire.Envelope{ID: uuid.NewString(), KeyID: "test", Digest: wire.HexHash([]byte("intent")),
		Ciphertext: make([]byte, 28), SchemaVersion: 2, Producer: "media"}
	raw, err := envelope.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !validJournalPayload(raw, envelope.ID, wire.HexHash(raw)) {
		t.Fatal("canonical Media envelope rejected")
	}
	type candidate struct {
		name     string
		raw      []byte
		id, hash string
	}
	cases := []candidate{
		{"different_id", raw, uuid.NewString(), wire.HexHash(raw)},
		{"different_bytes", append([]byte(" "), raw...), envelope.ID, wire.HexHash(raw)},
		{"different_saved_hash", raw, envelope.ID, wire.HexHash([]byte("another"))},
	}
	for _, producer := range []string{"memories", "identity", "archives"} {
		other := envelope
		other.Producer = producer
		body, _ := other.Encode()
		cases = append(cases, candidate{"other_producer_" + producer, body, envelope.ID, wire.HexHash(body)})
	}
	noncanonical := append([]byte(" "), raw...)
	cases = append(cases, candidate{"noncanonical_with_matching_hash", noncanonical, envelope.ID, wire.HexHash(noncanonical)})
	legacy := envelope
	legacy.Producer = ""
	legacy.SchemaVersion = 0
	body, _ := json.Marshal(legacy)
	cases = append(cases, candidate{"legacy_read_only_envelope", body, envelope.ID, wire.HexHash(body)})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if validJournalPayload(tc.raw, tc.id, tc.hash) {
				t.Fatal("invalid envelope accepted for delivery")
			}
		})
	}
}
