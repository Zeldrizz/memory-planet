package transport

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type authorityRoundTrip func(*http.Request) (*http.Response, error)

func (f authorityRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProtectedOwnerRouteUsesOneIdentityCall(t *testing.T) {
	server := facade(t, func(owner string, w http.ResponseWriter, _ *http.Request) {
		if owner != "memories" {
			t.Error("unexpected data owner")
		}
		_, _ = io.WriteString(w, `{"id":"memory"}`)
	})
	client := server.Clients["identity"]
	original := client.HTTP.Transport
	if original == nil {
		original = http.DefaultTransport
	}
	var calls atomic.Int32
	client.HTTP = &http.Client{Transport: authorityRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.URL.Path != "/internal/v1/delegations" {
			t.Error("separate session RPC was not eliminated")
		}
		return original.RoundTrip(r)
	})}
	server.Clients["identity"] = client
	requireStatus(t, request(t, server, "GET", "/api/v1/memories/"+actorID, "", nil), 200)
	if calls.Load() != 1 {
		t.Fatalf("identity calls=%d", calls.Load())
	}
}

func TestProtectedRouteRejectsInvalidAuthorityWithoutCallingOwner(t *testing.T) {
	for _, scenario := range []string{"revoked", "blocked", "deleting", "expired", "incomplete"} {
		t.Run(scenario, func(t *testing.T) {
			server := facade(t, func(string, http.ResponseWriter, *http.Request) { t.Error("invalid session reached an owner") })
			client := server.Clients["identity"]
			client.HTTP = &http.Client{Transport: authorityRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path != "/internal/v1/delegations" {
					t.Error("unexpected authorization endpoint")
				}
				status := 200
				result := delegationResult{Token: "scoped-proof", Session: Session{User: User{ID: actorID, State: "ACTIVE"}, ID: actorID, CSRF: "csrf-test", AuthVersion: 1, ExpiresAt: time.Now().Add(time.Hour)}}
				switch scenario {
				case "blocked":
					result.Session.Blocked = true
				case "deleting":
					result.Session.User.State = "DELETING"
				case "expired":
					result.Session.ExpiresAt = time.Now().Add(-time.Second)
				case "incomplete":
					result.Session.ID = ""
				case "revoked":
					status = 401
				}
				body, _ := json.Marshal(result)
				if status == 401 {
					body = []byte(`{"code":"authentication_required"}`)
				}
				return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(string(body))), Request: r}, nil
			})}
			server.Clients["identity"] = client
			expected := 401
			if scenario == "incomplete" {
				expected = 503
			}
			requireStatus(t, request(t, server, "GET", "/api/v1/memories/"+actorID, "", nil), expected)
		})
	}
}
