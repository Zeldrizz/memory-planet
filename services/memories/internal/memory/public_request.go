package memory

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"unicode/utf8"
)

// ValidPublicRequest verifies the exact frame constructed by HTTP transport.
// Derived effects (current metadata, omitted fields, deployment size policy)
// are deliberately outside that frame. Their original encrypted payload still
// has its independent integrity hash and is never replaced during a replay.
func (c Command) ValidPublicRequest() bool {
	// A decoded public body is at most 1 MiB; JSON HTML escaping can expand a
	// byte sixfold. The small envelope also carries the bounded If-Match header.
	if !utf8.Valid(c.PublicRequest) || len(c.PublicRequest) == 0 || len(c.PublicRequest) > (6<<20)+2048 {
		return false
	}
	digest := sha256.Sum256(c.PublicRequest)
	if !bytes.Equal(c.Hash, digest[:]) {
		return false
	}
	var frame struct {
		Body    json.RawMessage `json:"body"`
		Version *string         `json:"version"`
	}
	decoder := json.NewDecoder(bytes.NewReader(c.PublicRequest))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&frame) != nil || len(frame.Body) == 0 || frame.Version == nil {
		return false
	}
	canonical, err := json.Marshal(frame)
	return err == nil && bytes.Equal(c.PublicRequest, canonical)
}
