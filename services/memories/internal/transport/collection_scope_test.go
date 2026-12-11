package transport

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
)

func TestCollectionCommandsRefreshExplicitMembers(t *testing.T) {
	actor, owner, member, second := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	album := uuid.NewString()
	for _, test := range []struct {
		name, method, path, body string
		members                  []string
		status                   int
		failedMember             string
	}{
		{"create", "POST", "/api/v1/collections", `{ "title": "Together", "members": [{"user_id":"` + member + `","role":"editor"},{"user_id":"` + second + `","role":"viewer"}] }`, []string{member, second}, 204, ""},
		{"update", "PATCH", "/api/v1/collections/" + album, `{"members":[{"user_id":"` + member + `","role":"viewer"}]}`, []string{member}, 204, ""},
		{"rename-keeps-current-grants", "PATCH", "/api/v1/collections/" + album, `{"title":"New name"}`, nil, 204, ""},
		{"explicit-revocation", "PATCH", "/api/v1/collections/" + album, `{"members":[]}`, nil, 204, ""},
		{"private-album", "POST", "/api/v1/collections", `{"title":"Private"}`, nil, 204, ""},
		{"missing-authority", "POST", "/api/v1/collections", `{"title":"Together","members":[{"user_id":"` + member + `","role":"editor"}]}`, []string{member}, 503, member},
		{"invalid-member", "POST", "/api/v1/collections", `{"title":"Invalid","members":[{"user_id":"invalid","role":"editor"}]}`, nil, 400, ""},
		{"invalid-json", "POST", "/api/v1/collections", `{"members":`, nil, 400, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := &scopeDirectory{authorityFixture: authorityFixture{actor: actor}, fail: test.failedMember}
			relations := &scopeRelations{err: fault.New("dependency_unavailable")}
			server := Server{Authority: directory, Access: access.Service{Directory: directory, Relations: relations}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			calls := 0
			server.Within = func(_ context.Context, scope RequestScope, fn func(Repository) error) error {
				calls++
				want := append([]string{actor, owner}, test.members...)
				slices.Sort(want)
				got := make([]string, 0, len(scope.Snapshot.Statuses))
				for _, value := range scope.Snapshot.Statuses {
					got = append(got, value.ID)
				}
				slices.Sort(got)
				if !slices.Equal(got, want) || scope.Owner != owner {
					t.Fatal("album participants were not refreshed exactly", got, want)
				}
				return fn(nil)
			}
			mux := http.NewServeMux()
			mux.Handle(test.method+" "+map[string]string{"POST": "/api/v1/collections", "PATCH": "/api/v1/collections/{id}"}[test.method], server.authenticated(func(w http.ResponseWriter, r *http.Request, _ Principal) error {
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != test.body {
					t.Fatal("participant preparation changed the public request body", err)
				}
				w.WriteHeader(204)
				return nil
			}))
			request := httptest.NewRequest(test.method, test.path+"?owner_id="+owner, strings.NewReader(test.body))
			request.Header.Set("Authorization", "Bearer fixture")
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if response.Code != test.status || relations.calls != 0 {
				t.Fatal("collection scope status or unrelated owners", response.Code, response.Body.String(), relations.calls)
			}
			if (calls == 1) != (test.status == 204) {
				t.Fatal("invalid or incomplete members reached persistence", calls)
			}
		})
	}
}
