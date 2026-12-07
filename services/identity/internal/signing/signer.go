package signing

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/identitytls"
)

type Signer struct {
	KeyID string
	key   ed25519.PrivateKey
}

func Load(path, kid string) (*Signer, error) {
	source, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("delegation signing key unavailable")
	}
	block, rest := pem.Decode(source)
	if block == nil || len(rest) != 0 || block.Type != "PRIVATE KEY" {
		return nil, errors.New("invalid delegation key format")
	}
	decoded, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("invalid delegation key")
	}
	key, ok := decoded.(ed25519.PrivateKey)
	if !ok || len(key) != ed25519.PrivateKeySize || kid == "" {
		return nil, errors.New("Ed25519 signing key and ID required")
	}
	return &Signer{KeyID: kid, key: key}, nil
}

func (s *Signer) PublicKey() ed25519.PublicKey { return s.key.Public().(ed25519.PublicKey) }

func (s *Signer) PublicSet() any {
	return map[string]any{
		"keys": []map[string]string{
			{
				"kty": "OKP",
				"crv": "Ed25519",
				"use": "sig",
				"alg": "EdDSA",
				"kid": s.KeyID,
				"x":   base64.RawURLEncoding.EncodeToString(s.PublicKey()),
			},
		},
	}
}

// Issue assumes the caller has just checked the session and the permitted
// caller/audience/scope edge. Signing is intentionally confined to identity.
func (s *Signer) Issue(
	user, session string,
	version int64,
	caller, audience, scope string,
	depth int,
) (string, error) {
	return s.IssueUntil(
		user,
		session,
		version,
		caller,
		audience,
		scope,
		depth,
		time.Now().Add(delegation.MaxLifetime),
	)
}

// IssueUntil caps nested credentials at the parent expiry: exchanging a token
// must not extend its lifetime or turn a near-expiry token into a fresh session.
func (s *Signer) IssueUntil(
	user, session string,
	version int64,
	caller, audience, scope string,
	depth int,
	expiry time.Time,
) (string, error) {
	if version < 1 || depth < 1 || depth > 4 {
		return "", errors.New("invalid delegation attributes")
	}
	now := time.Now()
	if expiry.After(now.Add(delegation.MaxLifetime)) {
		expiry = now.Add(delegation.MaxLifetime)
	}
	if !expiry.After(now.Add(time.Second)) {
		return "", errors.New("delegation expires too soon")
	}
	claims := delegation.Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:   delegation.Issuer,
			Subject:  user,
			Audience: jwt.ClaimStrings{audience},
			IssuedAt: jwt.NewNumericDate(
				now,
			),
			ExpiresAt: jwt.NewNumericDate(expiry),
			ID:        uuid.NewString(),
		},
		SessionID:   session,
		AuthVersion: version,
		Caller:      identitytls.URI(caller),
		Scope:       scope,
		Depth:       depth,
	}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = s.KeyID
	return token.SignedString(s.key)
}
