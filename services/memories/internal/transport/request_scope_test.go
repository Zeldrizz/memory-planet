package transport

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	security "memoryplanet/platform/securetoken"
)

type scopeDirectory struct {
	authorityFixture
	requested [][]string
	fail      string
}

func (d *scopeDirectory) Statuses(_ context.Context, ids []string) (identity.StatusBatch, error) {
	d.requested = append(d.requested, slices.Clone(ids))
	out := identity.StatusBatch{}
	for _, id := range ids {
		if id == d.fail {
			return out, fault.New("dependency_unavailable")
		}
		out.Items = append(out.Items, identity.AccountStatus{ID: id, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "person_" + id[:8], DisplayName: "Person", Avatar: "planet-sage"})
	}
	return out, nil
}

type scopeRelations struct {
	owners []string
	calls  int
	err    error
}

func (r *scopeRelations) RelatedSubjects(_ context.Context, _ string, after string, limit int) ([]string, error) {
	r.calls++
	if r.err != nil {
		return nil, r.err
	}
	start := 0
	for start < len(r.owners) && r.owners[start] <= after {
		start++
	}
	return slices.Clone(r.owners[start:min(start+limit, len(r.owners))]), nil
}

func scopeToken(t *testing.T, keys security.Keyring, actor, author, prefix string) string {
	t.Helper()
	raw, err := json.Marshal(struct {
		Filter   memory.Filter   `json:"filter"`
		Viewport memory.Bounds   `json:"viewport"`
		Cell     memory.GridCell `json:"cell"`
		Route    string          `json:"route"`
	}{memory.Filter{Owner: "all", AuthorID: author}, memory.Bounds{West: 69, East: 70, South: 41, North: 42}, memory.GridCell{Size: 360.0 / 1024, Column: 709, Row: 373}, "selected-owner-route"})
	if err != nil {
		t.Fatal(err)
	}
	token, err := keys.EncodeCursor(security.Cursor{Actor: actor, Filter: prefix + string(raw), ID: uuid.NewString(), ExpiresAt: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func TestHTTPRequestsSelectOnlyRequiredOwners(t *testing.T) {
	actor, owner, other := uuid.NewString(), uuid.NewString(), uuid.NewString()
	keys := security.Keyring{Current: "v1", Keys: map[string][]byte{"v1": make([]byte, 32)}}
	for _, test := range []struct {
		name, method, path, body string
		related                  bool
		selected                 []string
		resourceOwner            string
	}{
		{"own-detail", "GET", "/api/v1/memories/" + uuid.NewString(), "", false, []string{actor}, actor},
		{"shared-detail", "GET", "/api/v1/memories/" + uuid.NewString() + "?owner_id=" + owner, "", false, []string{actor}, owner},
		{"own-write", "POST", "/api/v1/memories", "{}", false, []string{actor}, actor},
		{"shared-write", "POST", "/api/v1/memories?owner_id=" + owner, "{}", false, []string{actor}, owner},
		{"private-library", "GET", "/api/v1/tags", "", false, []string{actor}, actor},
		{"personal-albums", "GET", "/api/v1/collections", "", false, []string{actor}, actor},
		{"shared-albums", "GET", "/api/v1/collections?include_shared=true", "", true, nil, actor},
		{"complete-library", "GET", "/api/v1/memories", "", true, nil, actor},
		{"mine-includes-contributed-albums", "GET", "/api/v1/memories?owner=me", "", true, nil, actor},
		{"one-author", "GET", "/api/v1/memories?owner=friends&author_id=" + owner, "", false, []string{owner}, actor},
		{"complete-facets", "GET", "/api/v1/memory-filters", "", true, nil, actor},
		{"routed-cluster-author", "POST", "/api/v1/map/clusters/expand", `{"cluster_token":"` + scopeToken(t, keys, actor, owner, "routed-cluster-v1:") + `","limit":7}`, false, []string{owner}, actor},
		{"retained-token-author", "POST", "/api/v1/map/clusters/previews", `{"cluster_token":"` + scopeToken(t, keys, actor, owner, "cluster-v2:") + `"}`, false, []string{owner}, actor},
		{"cluster-all", "POST", "/api/v1/map/clusters/expand", `{"cluster_token":"` + scopeToken(t, keys, actor, "", "routed-cluster-v1:") + `"}`, true, nil, actor},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := &scopeDirectory{authorityFixture: authorityFixture{actor: actor}}
			relations := &scopeRelations{owners: []string{owner, other}}
			slices.Sort(relations.owners)
			if !test.related {
				relations.err = fault.New("dependency_unavailable")
			}
			server := Server{Authority: directory, Access: access.Service{Directory: directory, Relations: relations}, Keys: Keys{Cursor: keys}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			calls := 0
			server.Within = func(_ context.Context, scope RequestScope, fn func(Repository) error) error {
				calls++
				want := slices.Clone(test.selected)
				if test.related {
					want = []string{actor, owner, other}
				}
				slices.Sort(want)
				if scope.Owner != test.resourceOwner || scope.Snapshot.Actor != actor || !slices.Equal(scope.Candidates, want) {
					t.Fatalf("wrong scope: %#v, want candidates %v", scope, want)
				}
				return fn(nil)
			}
			handler := server.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				if p.Actor != actor || p.Owner != test.resourceOwner {
					t.Fatal("principal was rebound", p)
				}
				raw, err := io.ReadAll(r.Body)
				if err != nil || string(raw) != test.body {
					t.Fatal("selection consumed or changed request body", string(raw), err)
				}
				w.WriteHeader(204)
				return nil
			})
			r := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
			r.Header.Set("Authorization", "Bearer fixture")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != 204 || calls != 1 || (relations.calls > 0) != test.related {
				t.Fatal(w.Code, w.Body.String(), calls, relations.calls)
			}
		})
	}
}

func TestInvalidRoutingSelectionStopsBeforeOwnerRefresh(t *testing.T) {
	actor := uuid.NewString()
	keys := security.Keyring{Current: "v1", Keys: map[string][]byte{"v1": make([]byte, 32)}}
	for _, test := range []struct{ name, method, path, body string }{
		{"empty", "GET", "/api/v1/memories/x?owner_id=", ""},
		{"nil", "GET", "/api/v1/memories/x?owner_id=" + uuid.Nil.String(), ""},
		{"noncanonical", "GET", "/api/v1/memories/x?owner_id=" + strings.ToUpper(actor), ""},
		{"duplicate", "GET", "/api/v1/memories/x?owner_id=" + actor + "&owner_id=" + actor, ""},
		{"malformed-query", "GET", "/api/v1/memories/x?owner_id=%ZZ", ""},
		{"wrong-token-actor", "POST", "/api/v1/map/clusters/expand", `{"cluster_token":"` + scopeToken(t, keys, uuid.NewString(), "", "routed-cluster-v1:") + `"}`},
		{"unsigned-token", "POST", "/api/v1/map/clusters/expand", `{"cluster_token":"fake"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := &scopeDirectory{authorityFixture: authorityFixture{actor: actor}}
			server := Server{Authority: d, Access: access.Service{Directory: d, Relations: &scopeRelations{}}, Keys: Keys{Cursor: keys}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			server.Within = func(context.Context, RequestScope, func(Repository) error) error {
				t.Fatal("invalid selector reached SQL")
				return nil
			}
			r := httptest.NewRequest(test.method, test.path, strings.NewReader(test.body))
			r.Header.Set("Authorization", "Bearer fixture")
			w := httptest.NewRecorder()
			server.authenticated(func(http.ResponseWriter, *http.Request, Principal) error {
				t.Fatal("invalid selector reached handler")
				return nil
			}).ServeHTTP(w, r)
			if w.Code != 400 || len(d.requested) != 0 {
				t.Fatal(w.Code, w.Body.String(), d.requested)
			}
		})
	}
}

func TestAggregateScopeFailsClosedWithoutDroppingUnavailableOwners(t *testing.T) {
	actor, owner := uuid.NewString(), uuid.NewString()
	d := &scopeDirectory{authorityFixture: authorityFixture{actor: actor}, fail: owner}
	server := Server{Authority: d, Access: access.Service{Directory: d, Relations: &scopeRelations{owners: []string{owner}}}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	server.Within = func(context.Context, RequestScope, func(Repository) error) error {
		t.Fatal("partial authority reached SQL")
		return nil
	}
	r := httptest.NewRequest("GET", "/api/v1/memories", nil)
	r.Header.Set("Authorization", "Bearer fixture")
	w := httptest.NewRecorder()
	server.authenticated(func(http.ResponseWriter, *http.Request, Principal) error { t.Fatal("partial page escaped"); return nil }).ServeHTTP(w, r)
	if w.Code != 503 {
		t.Fatal(w.Code, w.Body.String())
	}
}
