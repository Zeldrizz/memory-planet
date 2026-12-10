package identity

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

const (
	SessionPurpose = "SESSION"
	VerifyPurpose  = "VERIFY_EMAIL"
	ResetPurpose   = "RESET_PASSWORD"
)

// TokenLookup is created only after the service has checked the complete token.
// A signed bucket is a routing hint; it never replaces the authoritative SQL
// check for expiry, revocation, account state and credential version.
type TokenLookup struct {
	Bucket  int
	Hash    []byte
	Purpose string
	Legacy  bool
}

func (key TokenLookup) Valid(purpose string) bool {
	if len(key.Hash) != 32 || key.Purpose != purpose || !tokenPurpose(purpose) {
		return false
	}
	if key.Legacy {
		return key.Bucket == -1
	}
	return key.Bucket >= 0 && key.Bucket < shards.BucketCount
}

// LegacyLocatorBucket addresses only legacy opaque tokens using their complete digest.
func (key TokenLookup) LegacyLocatorBucket() (int, error) {
	if !key.Legacy || !key.Valid(key.Purpose) {
		return 0, errors.New("invalid legacy routing token")
	}
	input := append([]byte(key.Purpose+"\x00"), key.Hash...)
	digest := sha256.Sum256(input)
	return int(digest[0])<<4 | int(digest[1])>>4, nil
}

type routingTokens struct{ keys security.Keyring }

func tokenPurpose(purpose string) bool {
	return purpose == SessionPurpose || purpose == VerifyPurpose || purpose == ResetPurpose
}

func canonicalSecret(value string) bool {
	if len(value) != 43 {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(value)
	return err == nil && len(raw) == 32 && base64.RawURLEncoding.EncodeToString(raw) == value
}

func (tokens routingTokens) issue(owner, purpose string) (string, []byte, error) {
	bucket, err := shards.OwnerBucket(owner)
	id := tokens.keys.Current
	if err != nil || !tokenPurpose(purpose) || len(id) == 0 || len(id) > 64 || strings.ContainsAny(id, "\x00\r\n") {
		return "", nil, errors.New("invalid routing token configuration")
	}
	nonce, _, err := security.Token()
	if err != nil {
		return "", nil, err
	}
	keyID := base64.RawURLEncoding.EncodeToString([]byte(id))
	payload := fmt.Sprintf("mp1.%s.%s.%03x.%s", keyID, purpose, bucket, nonce)
	// Independent HMAC domains separate routing proofs, CSRF and all other
	// formats even when the same versioned root keyring is used by Identity.
	mac, err := tokens.keys.MAC(id, "memory-planet/route-token/v1/"+purpose, payload)
	if err != nil {
		return "", nil, err
	}
	token := payload + "." + mac
	return token, security.Hash(token), nil
}

func (tokens routingTokens) lookup(token, purpose string) (TokenLookup, error) {
	invalid := errors.New("invalid routing token")
	if !tokenPurpose(purpose) || len(token) > 256 {
		return TokenLookup{}, invalid
	}
	if canonicalSecret(token) {
		// Legacy tokens have no trusted bucket. A sharded repository must use
		// an explicitly populated hash locator; it must never scan primaries.
		return TokenLookup{Bucket: -1, Hash: security.Hash(token), Purpose: purpose, Legacy: true}, nil
	}
	parts := strings.Split(token, ".")
	if len(parts) != 6 || parts[0] != "mp1" || parts[2] != purpose || len(parts[3]) != 3 || !canonicalSecret(parts[4]) {
		return TokenLookup{}, invalid
	}
	id, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(id) == 0 || len(id) > 64 || base64.RawURLEncoding.EncodeToString(id) != parts[1] || strings.ContainsAny(string(id), "\x00\r\n") {
		return TokenLookup{}, invalid
	}
	bucket, err := strconv.ParseUint(parts[3], 16, 12)
	if err != nil || fmt.Sprintf("%03x", bucket) != parts[3] {
		return TokenLookup{}, invalid
	}
	payload := strings.Join(parts[:5], ".")
	mac, err := tokens.keys.MAC(string(id), "memory-planet/route-token/v1/"+purpose, payload)
	if err != nil || !security.Equal(mac, parts[5]) {
		return TokenLookup{}, invalid
	}
	return TokenLookup{Bucket: int(bucket), Hash: security.Hash(token), Purpose: purpose}, nil
}
