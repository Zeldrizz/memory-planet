// Package privacy defines encrypted journal wire formats. The journal never
// receives plaintext intent targets or the keys used to decrypt them.
package privacy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
)

// The first four fields and their order preserve the original v1 encoding and
// receipt hashes. Missing schema_version denotes v1, which is read-only.
type Envelope struct {
	ID            string `json:"id"`
	KeyID         string `json:"key_id"`
	Digest        string `json:"digest"`
	Ciphertext    []byte `json:"ciphertext"`
	SchemaVersion int    `json:"schema_version,omitempty"`
	Producer      string `json:"producer,omitempty"`
}

type Receipt struct {
	ID        string `json:"id"`
	Reference string `json:"reference"`
}

type Manifest struct {
	Items  []Receipt `json:"items"`
	Count  int       `json:"count"`
	Digest string    `json:"digest"`
}

func HexHash(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}

func ProducerAllowed(producer string) bool {
	return producer == "identity" || producer == "memories" || producer == "media" || producer == "archives"
}

func (e Envelope) Validate() error {
	id, err := uuid.Parse(e.ID)
	if err != nil || id == uuid.Nil || id.String() != e.ID {
		return errors.New("invalid journal ID")
	}
	if len(e.Digest) != 64 || strings.Trim(e.Digest, "0123456789abcdef") != "" || len(e.KeyID) < 1 ||
		len(e.KeyID) > 64 ||
		strings.ContainsAny(e.KeyID, "\r\n\x00") ||
		len(e.Ciphertext) < 28 ||
		len(e.Ciphertext) > 1<<20 {
		return errors.New("invalid encrypted journal envelope")
	}
	if (e.SchemaVersion == 0 && e.Producer == "") || (e.SchemaVersion == 2 && ProducerAllowed(e.Producer)) {
		return nil
	}
	return errors.New("unsupported journal version or producer")
}

func (e Envelope) Encode() ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

func (e Envelope) EncryptionPurpose() string {
	if e.SchemaVersion == 0 {
		return "memory-planet/privacy/v1"
	}
	return "memory-planet/privacy/v2/" + e.Producer + "/" + e.ID
}
