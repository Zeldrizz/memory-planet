package delegation

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"memoryplanet/platform/identitytls"
)

func TestBoundCapabilityAndLiveRevocation(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Truncate(time.Second)
	claims := Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:   Issuer,
			Subject:  uuid.NewString(),
			Audience: jwt.ClaimStrings{"memories"},
			ID:       uuid.NewString(),
			IssuedAt: jwt.NewNumericDate(
				now,
			),
			ExpiresAt: jwt.NewNumericDate(now.Add(MaxLifetime)),
		},
		SessionID:   uuid.NewString(),
		AuthVersion: 1,
		Caller:      identitytls.URI("web-bff"),
		Scope:       "memory:user-command",
		Depth:       1,
	}
	sign := func(c Claims, kid string, method jwt.SigningMethod, key any) string {
		token := jwt.NewWithClaims(method, c)
		token.Header["kid"] = kid
		raw, err := token.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	raw := sign(claims, "v1", jwt.SigningMethodEdDSA, private)
	verifier := Verifier{Keys: map[string]ed25519.PublicKey{"v1": public}, Audience: "memories"}
	if _, err := verifier.Verify(raw, claims.Caller, claims.Scope, now); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*Claims)
	}{
		{"overlong", func(c *Claims) { c.ExpiresAt = jwt.NewNumericDate(now.Add(time.Minute)) }},
		{"wrong audience", func(c *Claims) { c.Audience = jwt.ClaimStrings{"media"} }},
		{"wrong caller", func(c *Claims) { c.Caller = identitytls.URI("archives") }},
		{"escalated scope", func(c *Claims) { c.Scope = "admin:command" }},
		{"missing issued time", func(c *Claims) { c.IssuedAt = nil }},
		{"too deep", func(c *Claims) { c.Depth = 5 }},
		{"bad subject", func(c *Claims) { c.Subject = "admin" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := claims
			test.mutate(&changed)
			if _, err := verifier.Verify(
				sign(changed, "v1", jwt.SigningMethodEdDSA, private),
				claims.Caller,
				claims.Scope,
				now,
			); err == nil {
				t.Fatal("invalid capability accepted")
			}
		})
	}
	if _, err := verifier.Verify(
		sign(claims, "unknown", jwt.SigningMethodEdDSA, private),
		claims.Caller,
		claims.Scope,
		now,
	); err == nil {
		t.Fatal("unknown key accepted")
	}
	if _, err := verifier.Verify(
		sign(claims, "v1", jwt.SigningMethodHS256, []byte(public)),
		claims.Caller,
		claims.Scope,
		now,
	); err == nil {
		t.Fatal("algorithm confusion accepted")
	}
	if _, err := verifier.Verify(raw, claims.Caller, claims.Scope, now.Add(36*time.Second)); err == nil {
		t.Fatal("expired token accepted")
	}
	uri, _ := url.Parse(claims.Caller)
	peer := &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
	calls := 0
	blocked := false
	denied := errors.New("session revoked")
	live := func(context.Context, Claims) error {
		calls++
		if blocked {
			return denied
		}
		return nil
	}
	if _, err := verifier.Authorize(context.Background(), raw, peer, claims.Scope, live); err != nil {
		t.Fatal(err)
	}
	blocked = true
	if _, err := verifier.Authorize(
		context.Background(),
		raw,
		peer,
		claims.Scope,
		live,
	); !errors.Is(
		err,
		denied,
	) {
		t.Fatal("revocation did not take effect")
	}
	if calls != 2 {
		t.Fatal("positive session status cached")
	}
	if _, err := verifier.Authorize(context.Background(), raw, peer, claims.Scope, nil); err == nil {
		t.Fatal("missing live status accepted")
	}
}
