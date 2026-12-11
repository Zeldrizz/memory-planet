package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/signing"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type sessionRepository struct {
	identity.Repository
	session identity.Session
	revoked bool
	calls   atomic.Int32
}

func (r *sessionRepository) FindSession(context.Context, identity.TokenLookup) (identity.Session, error) {
	r.calls.Add(1)
	if r.revoked {
		return identity.Session{}, fault.New("resource_not_found")
	}
	return r.session, nil
}

func TestDelegationChecksSessionAndMutationCSRFinOneLookup(t *testing.T) {
	for _, scenario := range []string{"read", "mutation", "missing-csrf", "blocked", "deleting", "revoked", "invalid-method", "wrong-scope"} {
		t.Run(scenario, func(t *testing.T) {
			ca := testkit.CA(t)
			files := ca.Issue(t, "identity")
			signer, err := signing.Load(files.Key, "test")
			if err != nil {
				t.Fatal(err)
			}
			repository := &sessionRepository{session: identity.Session{ID: uuid.NewString(), User: identity.User{ID: uuid.NewString(), State: "ACTIVE", AuthVersion: 3}, CSRFKeyID: "test", AbsoluteExpiresAt: time.Now().Add(time.Hour)}}
			keys := securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{9}, 32)}}
			auth, err := identity.NewService(repository, keys, keys, "http://localhost:8080")
			if err != nil {
				t.Fatal(err)
			}
			token := strings.Repeat("A", 43)
			csrf, err := keys.MAC("test", "memory-planet/csrf/v1", token)
			if err != nil {
				t.Fatal(err)
			}
			input := map[string]string{"audience": "memories", "scope": "memory:user-command", "method": "GET"}
			expected := 200
			switch scenario {
			case "mutation":
				input["method"] = "POST"
				input["csrf_token"] = csrf
			case "missing-csrf":
				input["method"] = "POST"
				expected = 403
			case "blocked":
				repository.session.User.Blocked = true
				expected = 401
			case "deleting":
				repository.session.User.State = "DELETING"
				expected = 401
			case "revoked":
				repository.revoked = true
				expected = 401
			case "invalid-method":
				input["method"] = "CONNECT"
				expected = 400
			case "wrong-scope":
				input["scope"] = "media:account-admin-read"
				expected = 403
			}
			server := Server{Auth: auth, Signer: signer, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			tls, err := identitytls.Server(files)
			if err != nil {
				t.Fatal(err)
			}
			api := httptest.NewUnstartedServer(server.Handler())
			api.TLS = tls
			api.StartTLS()
			defer api.Close()
			transport, err := identitytls.Client(ca.Issue(t, "web-bff"), "identity")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(transport)
			defer client.CloseIdleConnections()
			body, _ := json.Marshal(input)
			req, err := http.NewRequest("POST", api.URL+"/internal/v1/delegations", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Session "+token)
			req.Header.Set("Content-Type", "application/json")
			response, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != expected || repository.calls.Load() != 1 {
				t.Fatalf("status=%d lookups=%d expected=%d", response.StatusCode, repository.calls.Load(), expected)
			}
			if expected != 200 {
				return
			}
			var result struct {
				Token   string           `json:"token"`
				Session authoritySession `json:"session"`
			}
			if err = json.NewDecoder(response.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
			var claims delegation.Claims
			verified, err := jwt.ParseWithClaims(result.Token, &claims, func(*jwt.Token) (any, error) { return signer.PublicKey(), nil }, jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithAudience("memories"), jwt.WithIssuer(delegation.Issuer))
			if err != nil || !verified.Valid {
				t.Fatal("delegation signature or scope is invalid", err)
			}
			if claims.Subject != result.Session.User.ID || claims.SessionID != result.Session.ID || claims.AuthVersion != result.Session.AuthVersion || claims.Caller != identitytls.URI("web-bff") || claims.Scope != "memory:user-command" || result.Session.CSRF != csrf || result.Session.Blocked {
				t.Fatal("token and session use different authority facts")
			}
		})
	}
}
