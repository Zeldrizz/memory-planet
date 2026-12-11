package storagestage

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"memoryplanet/contracts/privacy"
	"memoryplanet/platform/shardstage"
)

// Keep the existing journal acknowledgement available to its owner. Staging
// neither creates a privacy job nor obtains new deletion authority.
func privacyHistory() shardstage.Projection {
	projection := owned("privacy_intents", "id", `id owner_id action targets payload_digest envelope envelope_hash
		state journal_reference created_at acknowledged_at`)
	projection.Transform = func(raw json.RawMessage) (json.RawMessage, error) {
		var row struct {
			ID           string  `json:"id"`
			State        string  `json:"state"`
			Envelope     string  `json:"envelope"`
			Digest       string  `json:"payload_digest"`
			Hash         string  `json:"envelope_hash"`
			Reference    string  `json:"journal_reference"`
			Acknowledged *string `json:"acknowledged_at"`
		}
		if json.Unmarshal(raw, &row) != nil || !strings.HasPrefix(row.Envelope, "\\x") {
			return nil, errors.New("invalid Media privacy history row")
		}
		if row.State != "DURABLE" {
			return nil, ErrPendingRemoval
		}
		data, err := hex.DecodeString(row.Envelope[2:])
		var envelope privacy.Envelope
		if err != nil || json.Unmarshal(data, &envelope) != nil || envelope.Validate() != nil ||
			envelope.ID != row.ID || envelope.Digest != row.Digest ||
			(envelope.SchemaVersion == 2 && envelope.Producer != "media") ||
			row.Acknowledged == nil || privacy.HexHash(data) != row.Hash || row.Reference != row.Hash {
			return nil, errors.New("Media privacy history has no matching journal receipt")
		}
		return raw, nil
	}
	return projection
}
