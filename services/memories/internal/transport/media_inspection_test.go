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

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type inspectionRepository struct {
	Repository
	status  wire.LogicalStatus
	denied  bool
	patches int
}

func (r *inspectionRepository) InspectAttachment(
	context.Context,
	string,
	string,
) (wire.LogicalStatus, error) {
	if r.denied {
		return wire.LogicalStatus{}, fault.New("resource_not_found")
	}
	return r.status, nil
}

func (r *inspectionRepository) UpdateMedia(
	context.Context,
	memory.Command,
	string,
	int64,
	*string,
	*string,
) (memory.Mutation, error) {
	r.patches++
	return memory.Mutation{}, nil
}

type inspectionExchange struct {
	inTransaction *bool
	calls         int
	t             *testing.T
}

func (e *inspectionExchange) Exchange(context.Context, string, string, string) (string, error) {
	if *e.inTransaction {
		e.t.Error("network exchange inside SQL transaction")
	}
	e.calls++
	return "scoped-owner", nil
}
func TestOwnerInspectionWaitsForCommitAndDeniesFriends(t *testing.T) {
	for _, scenario := range []string{"get", "patch", "failed-commit", "friend"} {
		t.Run(scenario, func(t *testing.T) {
			authority := authorityFixture{actor: uuid.NewString()}
			inTransaction := false
			exchange := &inspectionExchange{inTransaction: &inTransaction, t: t}
			repo := &inspectionRepository{
				status: wire.LogicalStatus{
					Fence:   wire.Fence{AssetID: uuid.NewString(), OwnerID: authority.actor},
					State:   "READY",
					Version: 7,
				},
				denied: scenario == "friend",
			}
			physicalCalls := 0
			remote := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				physicalCalls++
				if inTransaction {
					t.Error("physical metadata RPC inside SQL transaction")
				}
				if r.Header.Get("Authorization") != "Bearer scoped-owner" {
					t.Error("delegation missing")
				}
				_ = json.NewEncoder(w).
					Encode(wire.Inspection{Attempt: 3, OriginalAvailable: true, Metadata: json.RawMessage(`{}`)})
			}))
			defer remote.Close()
			server := Server{
				Authority:   authority,
				Access:      access.Service{Directory: authority, Relations: noRelations{}},
				Delegations: exchange,
				MediaRPC:    servicehttp.RPC{HTTP: remote.Client(), Endpoint: remote.URL},
				Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			server.Within = func(ctx context.Context, _ access.Snapshot, fn func(Repository) error) error {
				inTransaction = true
				err := fn(repo)
				inTransaction = false
				if err != nil {
					return err
				}
				if scenario == "failed-commit" {
					return fault.New("state_conflict")
				}
				return nil
			}
			server.mux = http.NewServeMux()
			server.mediaInspectionRoutes()
			method, path := "GET", "/api/v1/media/"+repo.status.Fence.AssetID+"/processing"
			if scenario == "patch" {
				method = "PATCH"
				path = "/api/v1/media/" + repo.status.Fence.AssetID
			}
			request := httptest.NewRequest(method, path, strings.NewReader(`{"caption":"new caption"}`))
			request.Header.Set("Authorization", "Bearer owner")
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", "stable-command")
			request.Header.Set("If-Match", `"media:`+repo.status.Fence.AssetID+`:7"`)
			response := httptest.NewRecorder()
			server.mux.ServeHTTP(response, request)
			if scenario == "failed-commit" || scenario == "friend" {
				if response.Code < 400 || exchange.calls != 0 || physicalCalls != 0 {
					t.Fatal(
						"rejected request reached physical metadata",
						response.Code,
						exchange.calls,
						physicalCalls,
					)
				}
			} else {
				var body wire.ProcessingStatus
				if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if response.Code != 200 || body.Version != 7 || body.Attempt != 3 || body.Phase != "READY" ||
					!body.OriginalAvailable {
					t.Fatal("logical/physical status lost", response.Code, body)
				}
				if scenario == "patch" && repo.patches != 1 {
					t.Fatal("missing mutation")
				}
			}
		})
	}
}
