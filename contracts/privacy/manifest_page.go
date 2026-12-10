package privacy

import (
	"encoding/hex"
	"errors"
	"strings"

	"github.com/google/uuid"
)

const MaxManifestPage = 1024

// ManifestRequestHeader identifies one first-page publication attempt across retries.
const ManifestRequestHeader = "X-Journal-Manifest-Request"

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

// Validate checks a single page. Only ManifestVerifier can attest the complete
// count, cross-page ordering and root after the final page has arrived.
func (p ManifestPage) Validate() error {
	if !validID(p.SnapshotID) || !validHash(p.Digest) || p.Items == nil || len(p.Items) > MaxManifestPage || uint64(len(p.Items)) > p.Count || (p.Count != 0 && len(p.Items) == 0) {
		return ErrManifest
	}
	if p.NextCursor != nil && (len(*p.NextCursor) < 1 || len(*p.NextCursor) > 1024) {
		return ErrManifest
	}
	previous := ""
	for _, item := range p.Items {
		if item.Digest != item.Reference || (previous != "" && item.ID <= previous) {
			return ErrManifest
		}
		if _, err := ReceiptBytes(item.Receipt); err != nil {
			return ErrManifest
		}
		previous = item.ID
	}
	if p.Count == uint64(len(p.Items)) {
		var verifier ManifestVerifier
		if err := verifier.Add(p); err != nil {
			return err
		}
	}
	return nil
}
