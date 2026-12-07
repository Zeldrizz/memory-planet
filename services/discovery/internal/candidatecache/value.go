// Package candidatecache caches only complete private index candidates. Cached
// identifiers never grant access: Memories still checks its current snapshot.
package candidatecache

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"

	wire "memoryplanet/contracts/discovery"
)

// 4096 UUIDs occupy less than 161 kB, including the signed envelope. Reading
// one extra byte distinguishes an oversized Redis value from a complete one.
const maxValueBytes = 164000

type envelope struct {
	Version int             `json:"version"`
	Value   json.RawMessage `json:"value"`
	MAC     string          `json:"mac"`
}

func cacheKey(q wire.CandidateQuery) (string, error) {
	if !q.Valid() {
		return "", errors.New("invalid candidate query")
	}
	b := q.Bounds
	// Normalize signed zero only; rounding coordinates could reuse an
	// incomplete list from a different viewport.
	for _, value := range []*float64{&b.West, &b.East, &b.South, &b.North} {
		if *value == 0 {
			*value = 0
		}
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(raw)
	return "candidates:" + q.OwnerID + ":" + strconv.FormatInt(q.Generation, 10) + ":" +
		strconv.FormatInt(q.Revision.Revision, 10) + ":" + q.RecoveryEpoch + ":" + hex.EncodeToString(hash[:]), nil
}

func digest(secret []byte, key string, value []byte) []byte {
	h := hmac.New(sha256.New, secret)
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(value)
	return h.Sum(nil)
}

func seal(secret []byte, key string, value wire.Candidates) ([]byte, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(envelope{Version: 1, Value: payload, MAC: hex.EncodeToString(digest(secret, key, payload))})
	if err == nil && len(raw) > maxValueBytes {
		return nil, errors.New("candidate cache value exceeds budget")
	}
	return raw, err
}

func strictJSON(raw []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("extra cache JSON value")
	}
	return nil
}

func unseal(secret []byte, key string, raw []byte, q wire.CandidateQuery) (wire.Candidates, bool) {
	var item envelope
	var out wire.Candidates
	if len(raw) == 0 || len(raw) > maxValueBytes || strictJSON(raw, &item) != nil || item.Version != 1 {
		return out, false
	}
	signature, err := hex.DecodeString(item.MAC)
	if err != nil || !hmac.Equal(signature, digest(secret, key, item.Value)) {
		return out, false
	}
	if strictJSON(item.Value, &out) != nil || out.IDs == nil || !out.ValidFor(q.Revision) {
		return wire.Candidates{}, false
	}
	return out, true
}

func clone(value wire.Candidates) wire.Candidates {
	value.IDs = append([]string{}, value.IDs...)
	return value
}
