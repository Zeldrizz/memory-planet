package privacy

import (
	"encoding/hex"
	"errors"
	"strings"

	"github.com/google/uuid"
)

const MaxManifestPage = 1024

// ManifestReceipt uses the hash of the exact encrypted envelope. Digest is
// explicit on the wire; Reference preserves the immutable producer receipt.
type ManifestReceipt struct {
	Receipt
	Digest string `json:"digest"`
}

// ManifestPage describes one immutable UUID-ordered snapshot, not a moving
// view of the journal. Count and Digest cover the complete snapshot.
type ManifestPage struct {
	SnapshotID string            `json:"snapshot_id"`
	NextCursor *string           `json:"next_cursor"`
	Items      []ManifestReceipt `json:"items"`
	Count      uint64            `json:"count"`
	Digest     string            `json:"digest"`
}

// ReceiptBytes is the canonical 48-byte entry in a manifest digest: UUID in
// network byte order followed by the SHA-256 of the encrypted envelope.
func ReceiptBytes(receipt Receipt) ([48]byte, error) {
	var encoded [48]byte
	id, err := uuid.Parse(receipt.ID)
	if err != nil || id == uuid.Nil || id.String() != receipt.ID || len(receipt.Reference) != 64 || strings.Trim(receipt.Reference, "0123456789abcdef") != "" {
		return encoded, errors.New("invalid journal receipt")
	}
	digest, err := hex.DecodeString(receipt.Reference)
	if err != nil {
		return encoded, err
	}
	copy(encoded[:16], id[:])
	copy(encoded[16:], digest)
	return encoded, nil
}
