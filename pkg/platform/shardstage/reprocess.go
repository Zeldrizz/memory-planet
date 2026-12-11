package shardstage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"memoryplanet/contracts/attachments"
)

// ReprocessFingerprints validates the frozen instruction and derives the
// request hashes before and after the planned cut.
func ReprocessFingerprints(action attachments.Action, source, target string) (string, string, error) {
	if action.Kind != "REPROCESS" || !action.Valid() {
		return "", "", errors.New("invalid reprocess instruction")
	}
	fingerprint := func(a attachments.Action) (string, error) {
		raw, err := json.Marshal(a)
		if err != nil {
			return "", err
		}
		digest := sha256.Sum256(raw)
		return hex.EncodeToString(digest[:]), nil
	}
	before, err := fingerprint(action)
	if err != nil {
		return "", "", err
	}
	if action.Fence.RecoveryEpoch == source {
		action.Fence.RecoveryEpoch = target
	}
	after, err := fingerprint(action)
	return before, after, err
}
