package transport

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/library"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

type libraryPageRepository struct {
	Repository
	actor  string
	kind   library.Kind
	shared bool
	limit  int
	cursor string
	calls  int
}

func (r *libraryPageRepository) ListLibrary(_ context.Context, actor string, kind library.Kind, shared bool,
	limit int, cursor string, _ security.Keyring) (paging.Page[library.Node], error) {
	r.actor, r.kind, r.shared, r.limit, r.cursor = actor, kind, shared, limit, cursor
	r.calls++
	return paging.Page[library.Node]{Items: []library.Node{{ID: uuid.NewString(), Title: "Visible album"}}, NextCursor: "signed-next"}, nil
}

func TestLibraryPageRouteDelegatesCompletePageAndWaitsForCommit(t *testing.T) {
	for _, mode := range []string{"shared", "own", "bad-limit", "bad-shared", "commit-failure"} {
		t.Run(mode, func(t *testing.T) {
			authority := authorityFixture{actor: uuid.NewString()}
			repo := &libraryPageRepository{}
			server := Server{Authority: authority, Access: access.Service{Directory: authority, Relations: noRelations{}},
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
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
			server.libraryRoutes()
			path := "/api/v1/collections?include_shared=true&limit=7&cursor=continuation"
			switch mode {
			case "own":
				path = "/api/v1/tags?limit=7&cursor=continuation"
			case "bad-limit":
				path = "/api/v1/collections?limit=0"
			case "bad-shared":
				path = "/api/v1/collections?include_shared=perhaps"
			}
			request := httptest.NewRequest(http.MethodGet, path, nil)
			request.Header.Set("Authorization", "Bearer fixture")
			response := httptest.NewRecorder()
			server.mux.ServeHTTP(response, request)
			if mode == "bad-limit" || mode == "bad-shared" {
				if response.Code < 400 || response.Code >= 500 || repo.calls != 0 {
					t.Fatal("invalid query reached the repository", response.Code, repo.calls)
				}
				return
			}
			if mode == "commit-failure" {
				if response.Code != 409 || strings.Contains(response.Body.String(), "Visible album") {
					t.Fatal("uncommitted page escaped", response.Code, response.Body.String())
				}
				return
			}
			wantKind, wantShared := library.Collection, true
			if mode == "own" {
				wantKind, wantShared = library.Tag, false
			}
			var page paging.Page[library.Node]
			if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || response.Code != 200 || len(page.Items) != 1 || page.NextCursor != "signed-next" {
				t.Fatal("complete page changed in transport", response.Code, page, err)
			}
			if repo.calls != 1 || repo.actor != authority.actor || repo.kind != wantKind || repo.shared != wantShared || repo.limit != 7 || repo.cursor != "continuation" {
				t.Fatal("library request scope lost", repo)
			}
		})
	}
}
