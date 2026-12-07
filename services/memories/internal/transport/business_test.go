package transport

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/observability"
	"memoryplanet/platform/fault"
)

type creationRecorder struct{ resources []observability.Resource }

func (r *creationRecorder) Created(resource observability.Resource) {
	r.resources = append(r.resources, resource)
}

func TestBusinessCreationRequiresCommitAndExcludesReplays(t *testing.T) {
	tests := []struct {
		name         string
		replayed     bool
		failCommit   bool
		failResponse bool
		want         int
	}{
		{name: "new committed resource", want: 1},
		{name: "idempotent replay", replayed: true},
		{name: "transaction rollback", failCommit: true},
		{name: "response construction failed", failResponse: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			authority := authorityFixture{actor: uuid.NewString()}
			recorder := &creationRecorder{}
			server := Server{
				Authority: authority,
				Access:    access.Service{Directory: authority, Relations: noRelations{}},
				Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
				Creations: recorder,
			}
			server.Within = func(_ context.Context, _ access.Snapshot, fn func(Repository) error) error {
				if err := fn(nil); err != nil {
					return err
				}
				if len(recorder.resources) != 0 {
					t.Fatal("creation observed before commit")
				}
				if test.failCommit {
					return fault.New("state_conflict")
				}
				return nil
			}
			handler := server.authenticated(func(w http.ResponseWriter, r *http.Request, p Principal) error {
				created(w, memory.Mutation{Status: http.StatusCreated, Replayed: test.replayed}, observability.Memory)
				if test.failResponse {
					return fault.New("dependency_unavailable")
				}
				return writeJSON(w, http.StatusCreated, map[string]string{"id": "fixture"})
			})
			request := httptest.NewRequest(http.MethodPost, "/api/v1/memories", nil)
			request.Header.Set("Authorization", "Bearer fixture")
			handler.ServeHTTP(httptest.NewRecorder(), request)
			if len(recorder.resources) != test.want {
				t.Fatalf("recorded %d creations, want %d", len(recorder.resources), test.want)
			}
		})
	}
}
