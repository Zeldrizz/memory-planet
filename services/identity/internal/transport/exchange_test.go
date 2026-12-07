package transport

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/signing"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type statusFixture struct {
	revoked atomic.Bool
	calls   atomic.Int32
}

func (*statusFixture) AccountStatus(context.Context, string) (wire.AccountStatus, error) {
	return wire.AccountStatus{}, nil
}
func (s *statusFixture) SessionActive(context.Context, wire.SessionStatus) error {
	s.calls.Add(1)
	if s.revoked.Load() {
		return fault.New("authentication_required")
	}
	return nil
}

func TestNestedDelegationCannotBroadenOrExtendAuthority(t *testing.T) {
	ca := testkit.CA(t)
	files := ca.Issue(t, "identity")
	signer, err := signing.Load(files.Key, "test")
	if err != nil {
		t.Fatal(err)
	}
	status := &statusFixture{}
	server := Server{Signer: signer, Accounts: status, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	mux := server.Handler()
	tlsConfig, err := identitytls.Server(files)
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(mux)
	api.TLS = tlsConfig
	api.StartTLS()
	defer api.Close()
	transport, err := identitytls.Client(ca.Issue(t, "media"), "identity")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(transport)
	defer client.CloseIdleConnections()
	user, session := uuid.NewString(), uuid.NewString()
	parentExpiry := time.Now().Add(15 * time.Second)
	parent, err := signer.IssueUntil(
		user,
		session,
		3,
		"web-bff",
		"media",
		"media:user-command",
		1,
		parentExpiry,
	)
	if err != nil {
		t.Fatal(err)
	}
	call := func(token, audience, scope string) (int, string) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"token": token, "audience": audience, "scope": scope})
		request, _ := http.NewRequest(
			http.MethodPost,
			api.URL+"/internal/v1/delegations/exchange",
			bytes.NewReader(body),
		)
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var out struct {
			Token string `json:"token"`
		}
		if err = json.NewDecoder(response.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, out.Token
	}
	code, token := call(parent, "memories", "memory:media-access")
	if code != 200 {
		t.Fatal("allowed edge rejected", code)
	}
	verifier := delegation.Verifier{
		Audience: "memories",
		Keys:     map[string]ed25519.PublicKey{"test": signer.PublicKey()},
	}
	claims, err := verifier.Verify(token, identitytls.URI("media"), "memory:media-access", time.Now())
	if err != nil || claims.Depth != 2 || claims.Subject != user || claims.ExpiresAt.After(parentExpiry) {
		t.Fatal("nested binding invalid", err)
	}
	if code, _ = call(parent, "memories", "memory:user-command"); code != 403 {
		t.Fatal("scope expanded", code)
	}
	other, _ := signer.Issue(user, session, 3, "web-bff", "archives", "archive:user-command", 1)
	if code, _ = call(other, "memories", "memory:media-access"); code != 403 {
		t.Fatal("wrong parent audience accepted", code)
	}
	deep, _ := signer.Issue(user, session, 3, "web-bff", "media", "media:user-command", 4)
	if code, _ = call(deep, "memories", "memory:media-access"); code != 403 {
		t.Fatal("chain depth bypassed", code)
	}
	code, token = call(parent, "archives", "archive:upload-command")
	if code != 200 {
		t.Fatal("import upload command rejected", code)
	}
	verifier.Audience = "archives"
	claims, err = verifier.Verify(token, identitytls.URI("media"), "archive:upload-command", time.Now())
	if err != nil || claims.Subject != user || claims.Depth != 2 || claims.ExpiresAt.After(parentExpiry) {
		t.Fatal("invalid import child", err)
	}
	if code, _ = call(parent, "archives", "archive:user-command"); code != 403 {
		t.Fatal("broad archive authority granted", code)
	}
	status.revoked.Store(true)
	if code, _ = call(parent, "memories", "memory:media-access"); code != 401 {
		t.Fatal("revocation cached", code)
	}
	if status.calls.Load() != 3 {
		t.Fatal("unexpected current-state checks", status.calls.Load())
	}
}
