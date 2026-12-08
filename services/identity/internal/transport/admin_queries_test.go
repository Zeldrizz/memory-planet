package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type adminPageRepository struct {
	calls    atomic.Int32
	scope    atomic.Value
	accounts []wire.Account
	last     atomic.Value
}

func (s *adminPageRepository) AdminCursorScope() string { return s.scope.Load().(string) }
func (s *adminPageRepository) AdminAccounts(_ context.Context, q administration.AccountQuery) ([]wire.Account, error) {
	s.calls.Add(1)
	s.last.Store(q)
	if q.After != "" {
		return []wire.Account{}, nil
	}
	return s.accounts, nil
}
func (s *adminPageRepository) AdminAudit(context.Context, administration.AuditQuery) ([]administration.Audit, error) {
	s.calls.Add(1)
	return []administration.Audit{}, nil
}

func TestAdminPagesBindContinuationToActorFilterOperationAndPlacement(t *testing.T) {
	ca := testkit.CA(t)
	keys := security.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{9}, 32)}}
	repo := &adminPageRepository{}
	repo.scope.Store("admin/v2/fixture/1")
	for range 51 {
		repo.accounts = append(repo.accounts, wire.Account{ID: uuid.NewString()})
	}
	actor := uuid.NewString()
	endpoint := func(actor string, admin bool) (string, *http.Client) {
		sessions := &sessionRepository{session: identity.Session{ID: uuid.NewString(), User: identity.User{ID: actor, IsAdmin: admin, State: "ACTIVE", AuthVersion: 1}, CSRFKeyID: "test", AbsoluteExpiresAt: time.Now().Add(time.Hour)}}
		auth, err := identity.NewService(sessions, keys, keys, "http://localhost:8080")
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewUnstartedServer((&Server{Auth: auth, AdminQueries: repo, CursorKeys: keys, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler())
		server.TLS, err = identitytls.Server(ca.Issue(t, "identity"))
		if err != nil {
			t.Fatal(err)
		}
		server.StartTLS()
		t.Cleanup(server.Close)
		clientTLS, err := identitytls.Client(ca.Issue(t, "web-bff"), "identity")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(clientTLS)
		t.Cleanup(client.CloseIdleConnections)
		return server.URL, client
	}
	origin, client := endpoint(actor, true)
	request := func(base string, c *http.Client, path string, out any) int {
		req, err := http.NewRequest("GET", base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Session "+strings.Repeat("A", 43))
		response, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if out != nil && response.StatusCode == 200 {
			if err := json.NewDecoder(response.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
		return response.StatusCode
	}
	first := paging.Page[wire.Account]{}
	if status := request(origin, client, "/internal/v1/admin/users?q=fixture&status=active", &first); status != 200 || len(first.Items) != 50 || first.NextCursor == "" {
		t.Fatal("first page", status, len(first.Items))
	}
	cutoff := repo.last.Load().(administration.AccountQuery).Cutoff
	if status := request(origin, client, "/internal/v1/admin/users?q=fixture&status=active&cursor="+url.QueryEscape(first.NextCursor), nil); status != 200 || repo.last.Load().(administration.AccountQuery).After != repo.accounts[49].ID || !repo.last.Load().(administration.AccountQuery).Cutoff.Equal(cutoff) {
		t.Fatal("continuation", status, repo.last)
	}
	before := repo.calls.Load()
	for _, path := range []string{
		"/internal/v1/admin/users?q=other&status=active&cursor=" + first.NextCursor,
		"/internal/v1/admin/users?q=fixture&status=blocked&cursor=" + first.NextCursor,
		"/internal/v1/admin/users?q=fixture&status=active&cursor=" + first.NextCursor + "x",
		"/internal/v1/admin/users?cursor=00000000-0000-4000-8000-000000000001",
		"/internal/v1/admin/audit?cursor=" + first.NextCursor,
		"/internal/v1/admin/audit?cursor=1",
	} {
		if status := request(origin, client, path, nil); status != 400 {
			t.Fatal("unsafe cursor", path, status)
		}
	}
	other, otherClient := endpoint(uuid.NewString(), true)
	if status := request(other, otherClient, "/internal/v1/admin/users?q=fixture&status=active&cursor="+first.NextCursor, nil); status != 400 {
		t.Fatal("other administrator reused cursor", status)
	}
	repo.scope.Store("admin/v2/fixture/2")
	if status := request(origin, client, "/internal/v1/admin/users?q=fixture&status=active&cursor="+first.NextCursor, nil); status != 400 {
		t.Fatal("stale placement cursor accepted", status)
	}
	plain, plainClient := endpoint(actor, false)
	if status := request(plain, plainClient, "/internal/v1/admin/users", nil); status != 403 {
		t.Fatal("cursor bypassed admin permission", status)
	}
	if repo.calls.Load() != before {
		t.Fatal("invalid continuation reached directory")
	}
}
