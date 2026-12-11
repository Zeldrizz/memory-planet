// Package delegation verifies identity-issued capabilities. Verification alone
// never grants access: Authorize additionally checks live session/account state.
package delegation

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"regexp"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"memoryplanet/platform/identitytls"
)

const Issuer = "memoryplanet-identity"
const MaxLifetime = 30 * time.Second

var ErrInvalid = errors.New("invalid service delegation")
var identifier = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

type Claims struct {
	jwt.RegisteredClaims
	SessionID   string `json:"session_id"`
	AuthVersion int64  `json:"auth_version"`
	Caller      string `json:"caller"`
	Scope       string `json:"scope"`
	Depth       int    `json:"depth"`
}

type Verifier struct {
	Keys     map[string]ed25519.PublicKey
	Audience string
}

type StatusCheck func(context.Context, Claims) error

func (v Verifier) Authorize(
	ctx context.Context,
	token string,
	peer *tls.ConnectionState,
	scope string,
	status StatusCheck,
) (Claims, error) {
	name, err := identitytls.Identity(peer)
	if err != nil || status == nil {
		return Claims{}, ErrInvalid
	}
	claims, err := v.Verify(token, identitytls.URI(name), scope, time.Now())
	if err != nil {
		return Claims{}, err
	}
	// Each request calls the authoritative identity endpoint. There is no positive
	// state cache here, including for still-cryptographically-valid tokens.
	if err := status(ctx, claims); err != nil {
		return Claims{}, err
	}
	return claims, nil
}

func (v Verifier) Verify(raw, caller, scope string, now time.Time) (Claims, error) {
	var claims Claims
	if len(raw) == 0 || len(raw) > 4096 || v.Audience == "" || scope == "" {
		return claims, ErrInvalid
	}
	token, err := jwt.ParseWithClaims(
		raw,
		&claims,
		func(token *jwt.Token) (any, error) {
			if token.Method != jwt.SigningMethodEdDSA || token.Header["typ"] != "JWT" ||
				len(token.Header) != 3 {
				return nil, ErrInvalid
			}
			kid, ok := token.Header["kid"].(string)
			if !ok || !identifier.MatchString(kid) || len(v.Keys[kid]) != ed25519.PublicKeySize {
				return nil, ErrInvalid
			}
			return v.Keys[kid], nil
		},
		jwt.WithValidMethods([]string{"EdDSA"}),
		jwt.WithIssuer(Issuer),
		jwt.WithAudience(v.Audience),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(5*time.Second),
		jwt.WithTimeFunc(func() time.Time { return now }),
		jwt.WithStrictDecoding(),
	)
	if err != nil || !token.Valid || claims.IssuedAt == nil || claims.ExpiresAt == nil {
		return Claims{}, ErrInvalid
	}
	lifetime := claims.ExpiresAt.Sub(claims.IssuedAt.Time)
	if lifetime <= 0 || lifetime > MaxLifetime || len(claims.Audience) != 1 || claims.Caller != caller ||
		claims.Scope != scope ||
		claims.AuthVersion < 1 ||
		claims.Depth < 1 ||
		claims.Depth > 4 {
		return Claims{}, ErrInvalid
	}
	for _, value := range []string{claims.Subject, claims.SessionID, claims.ID} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return Claims{}, ErrInvalid
		}
	}
	return claims, nil
}
