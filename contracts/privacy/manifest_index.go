package privacy

import "errors"

// ReceiptManifest exposes validated receipt coverage without requiring a whole
// manifest array. Runtime recovery uses the sealed on-disk implementation.
type ReceiptManifest interface {
	Validate() error
	Summary() ManifestSummary
	Reference(string) (string, error)
}

// These methods preserve validation of existing in-memory restore fixtures and
// legacy JSON-root attestations. They do not reinterpret a saved legacy root as
// the binary root of a new paged snapshot.
func (m Manifest) Summary() ManifestSummary {
	return ManifestSummary{Count: uint64(m.Count), Digest: m.Digest}
}
func (m Manifest) Reference(id string) (string, error) {
	for _, receipt := range m.Items {
		if receipt.ID == id {
			return receipt.Reference, nil
		}
	}
	return "", errors.New("journal receipt absent")
}
