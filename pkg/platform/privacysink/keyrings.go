package privacysink

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/securetoken"
)

// LoadReadKeys loads operator-only historical decryption keys. Keeping rings
// per producer avoids collisions when separate services use the same key ID.
func LoadReadKeys(path string) (map[string]securetoken.Keyring, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("private journal keyrings required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("journal keyrings unavailable")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return nil, errors.New("journal keyrings too large")
	}
	var keys map[string]securetoken.Keyring
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&keys) != nil || len(keys) == 0 {
		return nil, errors.New("invalid journal keyrings")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return nil, errors.New("trailing journal keyring data")
	}
	for owner, ring := range keys {
		if owner != "" && !wire.ProducerAllowed(owner) {
			return nil, errors.New("unknown journal keyring owner")
		}
		if len(ring.Keys) == 0 {
			return nil, errors.New("empty journal keyring")
		}
		for id, key := range ring.Keys {
			if id == "" || len(key) != 32 {
				return nil, errors.New("invalid journal decryption key")
			}
		}
	}
	return keys, nil
}
