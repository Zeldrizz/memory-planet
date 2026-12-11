// Package identityclient performs current authentication checks against identity.
// Only public verification keys are cached. Session/owner results never are.
package identityclient

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"encoding/base64"
	"net/http"
	"sync"
	"time"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type Client struct {
	RPC       servicehttp.RPC
	Audience  string
	mu        sync.Mutex
	keys      map[string]ed25519.PublicKey
	refreshed time.Time
}

func (c *Client) Authorize(
	ctx context.Context,
	token string,
	peer *tls.ConnectionState,
	scope string,
) (delegation.Claims, error) {
	keys, err := c.publicKeys(ctx)
	if err != nil {
		return delegation.Claims{}, err
	}
	verifier := delegation.Verifier{Audience: c.Audience, Keys: keys}
	claims, err := verifier.Authorize(
		ctx,
		token,
		peer,
		scope,
		func(ctx context.Context, claims delegation.Claims) error {
			return c.RPC.Call(ctx, http.MethodPost, "/internal/v1/sessions/check", "", wire.SessionStatus{
				UserID: claims.Subject, SessionID: claims.SessionID, AuthVersion: claims.AuthVersion}, nil)
		},
	)
	if err == delegation.ErrInvalid {
		return claims, fault.New("authentication_required")
	}
	return claims, err
}

func (c *Client) publicKeys(ctx context.Context) (map[string]ed25519.PublicKey, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.keys) > 0 && time.Since(c.refreshed) < 15*time.Second {
		return c.keys, nil
	}
	var response struct {
		Keys []struct{ Kty, Crv, Use, Alg, Kid, X string } `json:"keys"`
	}
	if err := c.RPC.Call(ctx, http.MethodGet, "/internal/v1/keys", "", nil, &response); err != nil {
		return nil, err
	}
	if len(response.Keys) < 1 || len(response.Keys) > 8 {
		return nil, fault.New("dependency_unavailable")
	}
	keys := map[string]ed25519.PublicKey{}
	for _, key := range response.Keys {
		raw, err := base64.RawURLEncoding.DecodeString(key.X)
		if err != nil || len(raw) != ed25519.PublicKeySize || key.Kty != "OKP" || key.Crv != "Ed25519" ||
			key.Use != "sig" || key.Alg != "EdDSA" || key.Kid == "" || keys[key.Kid] != nil {
			return nil, fault.New("dependency_unavailable")
		}
		keys[key.Kid] = ed25519.PublicKey(raw)
	}
	c.keys = keys
	c.refreshed = time.Now()
	return keys, nil
}

func (c *Client) Status(ctx context.Context, owner string) (wire.AccountStatus, error) {
	var result wire.AccountStatus
	err := c.RPC.Call(ctx, http.MethodGet, "/internal/v1/accounts/"+owner+"/status", "", nil, &result)
	return result, err
}

func (c *Client) Statuses(ctx context.Context, ids []string) (wire.StatusBatch, error) {
	var result wire.StatusBatch
	err := c.RPC.Call(
		ctx,
		http.MethodPost,
		"/internal/v1/subjects/status:batch",
		"",
		wire.IDsRequest{IDs: ids},
		&result,
	)
	return result, err
}

func (c *Client) Exchange(ctx context.Context, token, audience, scope string) (string, error) {
	var out struct {
		Token string `json:"token"`
	}
	err := c.RPC.Call(ctx, http.MethodPost, "/internal/v1/delegations/exchange", "", map[string]string{
		"token": token, "audience": audience, "scope": scope}, &out)
	if err == nil && out.Token == "" {
		err = fault.New("dependency_unavailable")
	}
	return out.Token, err
}
