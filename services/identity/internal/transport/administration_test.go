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

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type adminRepository struct {
	admission wire.Admission
	calls     atomic.Int32
}

func (s *adminRepository) AdmitAdmin(_ context.Context, in wire.Command) (wire.Admission, error) {
	s.calls.Add(1)
	if in.ActorID != s.admission.Command.ActorID || in.SessionID != s.admission.Command.SessionID || in.AuthVersion != s.admission.Command.AuthVersion {
		return wire.Admission{}, fault.New("operation_not_allowed")
	}
	return s.admission, nil
}
func (s *adminRepository) AdminAdmissionFor(_ context.Context, actor, id string) (wire.Admission, error) {
	s.calls.Add(1)
	if actor != s.admission.Command.ActorID || id != s.admission.ID {
		return wire.Admission{}, fault.New("resource_not_found")
	}
	return s.admission, nil
}
func (s *adminRepository) AdminReceiptFor(_ context.Context, actor string, in wire.Receipt) error {
	s.calls.Add(1)
	if actor != s.admission.Command.ActorID || in.CommandID != s.admission.ID {
		return fault.New("resource_not_found")
	}
	if !bytes.Equal(in.BindingHash, s.admission.BindingHash) {
		return fault.New("idempotency_conflict")
	}
	return nil
}

func TestAdminCommandsRouteByVerifiedAuthor(t *testing.T) {
	ca := testkit.CA(t)
	repository := &adminRepository{admission: wire.Admission{ID: uuid.NewString(), State: "ACCEPTED", BindingHash: bytes.Repeat([]byte{1}, 32), Command: wire.Command{ActorID: uuid.NewString(), SessionID: uuid.NewString(), AuthVersion: 3, Action: "quota.override"}}}
	sessions := &sessionRepository{session: identity.Session{ID: repository.admission.Command.SessionID, User: identity.User{ID: repository.admission.Command.ActorID, IsAdmin: true, State: "ACTIVE", AuthVersion: 3}, CSRFKeyID: "test", AbsoluteExpiresAt: time.Now().Add(time.Hour)}}
	keys := securetoken.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{9}, 32)}}
	auth, err := identity.NewService(sessions, keys, keys, "http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer((&Server{Auth: auth, Administration: repository, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler())
	api.TLS, err = identitytls.Server(ca.Issue(t, "identity"))
	if err != nil {
		t.Fatal(err)
	}
	api.StartTLS()
	t.Cleanup(api.Close)
	actor := repository.admission.Command.ActorID
	token := strings.Repeat("A", 43)
	for _, tc := range []struct {
		name, workload, query string
		receipt, admin        bool
		hash                  []byte
		status                int
		calls                 int32
	}{
		{name: "media author", workload: "media", query: "?actor=" + actor, status: 200, calls: 1},
		{name: "missing author", workload: "media", status: 400},
		{name: "duplicate author", workload: "media", query: "?actor=" + actor + "&actor=" + actor, status: 400},
		{name: "nil author", workload: "media", query: "?actor=" + uuid.Nil.String(), status: 400},
		{name: "noncanonical author", workload: "media", query: "?actor=" + strings.ToUpper(actor), status: 400},
		{name: "foreign author", workload: "media", query: "?actor=" + uuid.NewString(), status: 404, calls: 1},
		{name: "unrelated workload", workload: "archives", query: "?actor=" + actor, status: 403},
		{name: "bff session author overrides hint", workload: "web-bff", query: "?actor=" + uuid.NewString(), admin: true, status: 200, calls: 1},
		{name: "bff nonadmin", workload: "web-bff", status: 403},
		{name: "receipt", workload: "media", query: "?actor=" + actor, receipt: true, hash: repository.admission.BindingHash, status: 204, calls: 1},
		{name: "receipt missing author", workload: "media", receipt: true, hash: repository.admission.BindingHash, status: 400},
		{name: "receipt foreign author", workload: "media", query: "?actor=" + uuid.NewString(), receipt: true, hash: repository.admission.BindingHash, status: 404, calls: 1},
		{name: "receipt wrong binding", workload: "media", query: "?actor=" + actor, receipt: true, hash: bytes.Repeat([]byte{2}, 32), status: 409, calls: 1},
		{name: "receipt short binding", workload: "media", query: "?actor=" + actor, receipt: true, hash: []byte{1}, status: 400},
		{name: "receipt wrong workload", workload: "web-bff", query: "?actor=" + actor, receipt: true, hash: repository.admission.BindingHash, admin: true, status: 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessions.session.User.IsAdmin = tc.admin
			tls, err := identitytls.Client(ca.Issue(t, tc.workload), "identity")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(tls)
			t.Cleanup(client.CloseIdleConnections)
			path := "/internal/v1/admin/commands/" + repository.admission.ID
			method := "GET"
			var body io.Reader
			if tc.receipt {
				method = "PUT"
				path += "/receipt"
				raw, _ := json.Marshal(wire.Receipt{CommandID: repository.admission.ID, BindingHash: tc.hash})
				body = bytes.NewReader(raw)
			}
			request, err := http.NewRequest(method, api.URL+path+tc.query, body)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Authorization", "Session "+token)
			if tc.receipt {
				request.Header.Set("Content-Type", "application/json")
			}
			before := repository.calls.Load()
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode != tc.status || repository.calls.Load()-before != tc.calls {
				t.Fatalf("status=%d calls=%d", response.StatusCode, repository.calls.Load()-before)
			}
		})
	}
}
