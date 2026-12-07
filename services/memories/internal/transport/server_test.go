package transport

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type authorityFixture struct {
	Authority
	actor string
}

func (a authorityFixture) Authorize(
	context.Context,
	string,
	*tls.ConnectionState,
	string,
) (delegation.Claims, error) {
	var claims delegation.Claims
	claims.Subject = a.actor
	return claims, nil
}
func (a authorityFixture) Statuses(context.Context, []string) (wire.StatusBatch, error) {
	return wire.StatusBatch{
		Items: []wire.AccountStatus{
			{ID: a.actor, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "test_actor", DisplayName: "Test actor", Avatar: "planet-sage"},
		},
	}, nil
}
func (a authorityFixture) Profiles(context.Context, []string) (wire.ProfileBatch, error) {
	return wire.ProfileBatch{Items: []wire.ProfileCard{{ID: a.actor, Version: 1}}}, nil
}

type noRelations struct{}

func (noRelations) RelatedSubjects(context.Context, string, string, int) ([]string, error) {
	return []string{}, nil
}

func TestResponseWaitsForCommit(t *testing.T) {
	authority := authorityFixture{actor: uuid.NewString()}
	server := Server{
		Authority: authority,
		Access:    access.Service{Directory: authority, Relations: noRelations{}},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	server.Within = func(_ context.Context, _ access.Snapshot, fn func(Repository) error) error {
		if err := fn(nil); err != nil {
			t.Fatal(err)
		}
		return fault.New("state_conflict") // Models a deferred constraint at commit.
	}
	handler := server.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
		w.Header().Set("ETag", `"must-not-escape"`)
		return writeJSON(w, 201, map[string]string{"id": "must-not-escape"})
	})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/memories", nil)
	request.Header.Set("Authorization", "Bearer fixture")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 409 || strings.Contains(response.Body.String(), "must-not-escape") ||
		response.Header().Get("ETag") != "" {
		t.Fatal("uncommitted success escaped", response.Code, response.Body.String())
	}
}
func TestPrivateRoutesRejectOtherWorkloads(t *testing.T) {
	ca := testkit.CA(t)
	server := Server{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	config, err := identitytls.Server(ca.Issue(t, "memories"))
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(server.Handler())
	api.TLS = config
	api.StartTLS()
	defer api.Close()
	for _, workload := range []string{"web-bff", "media", "archives"} {
		config, err := identitytls.Client(ca.Issue(t, workload), "memories")
		if err != nil {
			t.Fatal(err)
		}
		client := servicehttp.Client(config)
		cases := []struct{ method, path string }{
			{http.MethodPut, "/internal/v1/accounts/" + uuid.NewString() + "/provision"},
		}
		if workload != "web-bff" {
			cases = append(
				cases,
				struct{ method, path string }{http.MethodGet, "/internal/v1/public/api/v1/memories"},
			)
		}
		if workload != "media" {
			cases = append(
				cases,
				struct{ method, path string }{
					http.MethodPost,
					"/internal/v1/attachments/" + uuid.NewString() + ":activate",
				},
			)
		}
		for _, item := range cases {
			request, _ := http.NewRequest(item.method, api.URL+item.path, nil)
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != 403 {
				t.Fatalf("%s accessed %s: %d", workload, item.path, response.StatusCode)
			}
		}
		client.CloseIdleConnections()
	}
}
