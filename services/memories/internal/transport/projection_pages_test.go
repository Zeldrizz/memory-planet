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
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/paging"
	security "memoryplanet/platform/securetoken"
)

type projectionPageRepository struct {
	Repository
	actor, id, cursor string
	limit, calls      int
}

func (r *projectionPageRepository) ListMemoryActivity(_ context.Context, actor, id string, limit int, cursor string, _ security.Keyring) (paging.Page[memory.Activity], error) {
	r.actor, r.id, r.limit, r.cursor = actor, id, limit, cursor
	r.calls++
	return paging.Page[memory.Activity]{Items: []memory.Activity{{ID: uuid.NewString(), ActorName: "Current author", Action: "memory.updated", Fields: []string{"title"}}}, NextCursor: "activity-next"}, nil
}
func (r *projectionPageRepository) ListMemoryFilters(_ context.Context, actor string, limit int, cursor string, _ security.Keyring) (paging.Page[memory.Facet], error) {
	r.actor, r.limit, r.cursor = actor, limit, cursor
	r.calls++
	return paging.Page[memory.Facet]{Items: []memory.Facet{{Kind: "authors", ID: uuid.NewString(), Name: "Current author"}, {Kind: "tags", ID: uuid.NewString(), Name: "Selected tag"}}, NextCursor: "facets-next"}, nil
}
func TestProjectionRoutesForwardCompletePagesAfterCommit(t *testing.T) {
	for _, route := range []string{"activity", "facets"} {
		for _, mode := range []string{"normal", "bad-limit", "commit-failure"} {
			t.Run(route+"/"+mode, func(t *testing.T) {
				authority := authorityFixture{actor: uuid.NewString()}
				repo := &projectionPageRepository{}
				server := Server{Authority: authority, Access: access.Service{Directory: authority, Relations: noRelations{}}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
				server.Within = func(_ context.Context, _ access.Snapshot, fn func(Repository) error) error {
					if err := fn(repo); err != nil {
						return err
					}
					if mode == "commit-failure" {
						return fault.New("state_conflict")
					}
					return nil
				}
				server.mux = http.NewServeMux()
				server.memoryRoutes()
				id := uuid.NewString()
				path := "/api/v1/memories/" + id + "/activity?limit=7&cursor=opaque"
				if route == "facets" {
					path = "/api/v1/memory-filters?limit=7&cursor=opaque"
				}
				if mode == "bad-limit" {
					path = strings.Replace(path, "limit=7", "limit=0", 1)
				}
				request := httptest.NewRequest(http.MethodGet, path, nil)
				request.Header.Set("Authorization", "Bearer fixture")
				response := httptest.NewRecorder()
				server.mux.ServeHTTP(response, request)
				if mode == "bad-limit" {
					if response.Code != 400 || repo.calls != 0 {
						t.Fatal("invalid limit reached repository", response.Code, repo.calls)
					}
					return
				}
				if mode == "commit-failure" {
					if response.Code != 409 || strings.Contains(response.Body.String(), "Current author") {
						t.Fatal("uncommitted data escaped", response.Code, response.Body.String())
					}
					return
				}
				if response.Code != 200 || repo.calls != 1 || repo.actor != authority.actor || repo.limit != 7 || repo.cursor != "opaque" {
					t.Fatal(response.Code, repo)
				}
				if route == "activity" {
					var page paging.Page[memory.Activity]
					if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || page.NextCursor != "activity-next" || len(page.Items) != 1 || repo.id != id {
						t.Fatal(page, err)
					}
				} else {
					var page struct {
						Authors, Categories, Tags, Collections []memory.Facet
						NextCursor                             string `json:"next_cursor"`
						Limit                                  int    `json:"limit_per_facet"`
					}
					if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil || page.NextCursor != "facets-next" || page.Limit != 7 || len(page.Authors) != 1 || len(page.Tags) != 1 || page.Categories == nil || page.Collections == nil {
						t.Fatal(page, err)
					}
				}
			})
		}
	}
}
