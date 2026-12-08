package transport

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type operatorRepository struct{ calls atomic.Int32 }

func (s *operatorRepository) OperatorRole(_ context.Context, c wire.RoleCommand) (wire.RoleResult, error) {
	s.calls.Add(1)
	return wire.RoleResult{UserID: c.OwnerID, IsAdmin: c.Action == "grant-admin"}, nil
}

func TestOperatorRoleRequiresOperatorWorkloadWithoutBrowserAuthority(t *testing.T) {
	ca := testkit.CA(t)
	repository := &operatorRepository{}
	api := httptest.NewUnstartedServer((&Server{Operator: repository, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler())
	var err error
	api.TLS, err = identitytls.Server(ca.Issue(t, "identity"))
	if err != nil {
		t.Fatal(err)
	}
	api.StartTLS()
	t.Cleanup(api.Close)
	body, err := json.Marshal(wire.RoleCommand{ExpectedVersion: 1, CommandID: uuid.NewString(), OwnerID: uuid.NewString(), Action: "grant-admin", Reason: "Operator request"})
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []string{"web-bff", "media", "memories", "operator"} {
		tls, err := identitytls.Client(ca.Issue(t, role), "identity")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(tls)
		t.Cleanup(client.CloseIdleConnections)
		req, err := http.NewRequest("POST", api.URL+"/internal/v1/operator/admin-role", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		expected := 403
		if role == "operator" {
			expected = 200
		}
		if response.StatusCode != expected {
			t.Fatal(role, response.StatusCode)
		}
	}
	tls, err := identitytls.Client(ca.Issue(t, "operator"), "identity")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(tls)
	defer client.CloseIdleConnections()
	req, err := http.NewRequest("POST", api.URL+"/internal/v1/operator/admin-role", strings.NewReader(`{"command_id":"`+uuid.NewString()+`","owner_id":"`+uuid.NewString()+`","action":"grant-admin","reason":"Missing version"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != 400 {
		t.Fatal("missing expected version reached privileged repository", response.StatusCode)
	}

	if repository.calls.Load() != 1 {
		t.Fatal("ordinary workload reached privileged repository", repository.calls.Load())
	}
}
