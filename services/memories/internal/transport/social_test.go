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

	"github.com/google/uuid"
	"memoryplanet/memories/internal/access"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

type socialPageRepository struct {
	Repository
	actor, kind, direction, id, category, memory, cursor string
	groups                                               []string
	limit, calls                                         int
}

func (r *socialPageRepository) result() paging.Page[json.RawMessage] {
	r.calls++
	return paging.Page[json.RawMessage]{Items: []json.RawMessage{json.RawMessage(`{"id":"00000000-0000-0000-0000-000000000001","user_id":"00000000-0000-0000-0000-000000000002","display_name":"Visible person"}`)}, NextCursor: "signed-social"}
}
func (r *socialPageRepository) ListSocial(_ context.Context, actor, kind, direction string, limit int, cursor string, _ security.Keyring) (paging.Page[json.RawMessage], error) {
	r.actor, r.kind, r.direction, r.limit, r.cursor = actor, kind, direction, limit, cursor
	return r.result(), nil
}
func (r *socialPageRepository) ListGroupMembers(_ context.Context, actor, id string, limit int, cursor string, _ security.Keyring) (paging.Page[json.RawMessage], error) {
	r.actor, r.id, r.limit, r.cursor = actor, id, limit, cursor
	return r.result(), nil
}
func (r *socialPageRepository) PreviewAudience(_ context.Context, actor, category, memory string, groups []string, limit int, cursor string, _ security.Keyring) (paging.Page[json.RawMessage], error) {
	r.actor, r.category, r.memory, r.groups, r.limit, r.cursor = actor, category, memory, slices.Clone(groups), limit, cursor
	return r.result(), nil
}
func TestSocialRoutesDelegateCompletePagesAndWaitForCommit(t *testing.T) {
	for _, mode := range []string{"friends", "members", "category", "memory", "bad-limit", "bad-direction", "commit-failure"} {
		t.Run(mode, func(t *testing.T) {
			authority := authorityFixture{actor: uuid.NewString()}
			repo := &socialPageRepository{}
			server := Server{Authority: authority, Access: access.Service{Directory: authority, Relations: noRelations{}}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			server.Within = func(ctx context.Context, _ access.Snapshot, fn func(Repository) error) error {
				if err := fn(repo); err != nil {
					return err
				}
				if mode == "commit-failure" {
					return fault.New("state_conflict")
				}
				return nil
			}
			server.mux = http.NewServeMux()
			server.socialRoutes()
			id := uuid.NewString()
			method, path, body := http.MethodGet, "/api/v1/friends?direction=outgoing&limit=7&cursor=continue", ""
			switch mode {
			case "members":
				path = "/api/v1/audience-groups/" + id + "/members?limit=7&cursor=continue"
			case "category":
				method = http.MethodPost
				path = "/api/v1/access-categories/" + id + "/audience-preview?limit=7&cursor=continue"
				body = "{}"
			case "memory":
				path = "/api/v1/memories/" + id + "/audience-preview?limit=7&cursor=continue"
			case "bad-limit":
				path = "/api/v1/friends?limit=0"
			case "bad-direction":
				path = "/api/v1/friend-requests?direction=sideways"
			}
			request := httptest.NewRequest(method, path, strings.NewReader(body))
			request.Header.Set("Authorization", "Bearer fixture")
			if body != "" {
				request.Header.Set("Content-Type", "application/json")
			}
			response := httptest.NewRecorder()
			server.mux.ServeHTTP(response, request)
			if mode == "bad-limit" || mode == "bad-direction" {
				if response.Code != 400 || repo.calls != 0 {
					t.Fatal("invalid query reached repository", response.Code, repo.calls)
				}
				return
			}
			if mode == "commit-failure" {
				if response.Code != 409 || strings.Contains(response.Body.String(), "Visible person") {
					t.Fatal("uncommitted social data escaped", response.Code, response.Body.String())
				}
				return
			}
			var page paging.Page[json.RawMessage]
			if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || response.Code != 200 || len(page.Items) != 1 || page.NextCursor != "signed-social" {
				t.Fatal(response.Code, page, err)
			}
			if repo.calls != 1 || repo.actor != authority.actor || repo.limit != 7 || repo.cursor != "continue" {
				t.Fatal("request scope lost", repo)
			}
			switch mode {
			case "friends":
				if repo.kind != "friends" || repo.direction != "outgoing" {
					t.Fatal(repo)
				}
			case "members":
				if repo.id != id {
					t.Fatal(repo)
				}
			case "category":
				if repo.category != id || repo.memory != "" || repo.groups == nil || len(repo.groups) != 0 {
					t.Fatal("empty proposed groups became defaults", repo)
				}
			case "memory":
				if repo.memory != id || repo.category != "" || repo.groups != nil {
					t.Fatal("effective audience scope changed", repo)
				}
			}
			if mode == "category" || mode == "memory" {
				var flags map[string]any
				_ = json.Unmarshal(response.Body.Bytes(), &flags)
				if flags["preview_only"] != true || (flags["effective_now"] == true) != (mode == "memory") {
					t.Fatal("preview flags changed", flags)
				}
			}
		})
	}
}
