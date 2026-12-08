package transport

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type proofRepository struct {
	Deletions
	owner, workflow string
	calls           atomic.Int32
}

func (r *proofRepository) DeletionProofFor(_ context.Context, owner, workflow string) (wire.DeleteProof, error) {
	r.calls.Add(1)
	if owner != r.owner || workflow != r.workflow {
		return wire.DeleteProof{}, fault.New("resource_not_found")
	}
	return wire.DeleteProof{Command: wire.DeleteCommand{OwnerID: owner, WorkflowID: workflow, Generation: 2, RecoveryEpoch: uuid.NewString()}, JournalReference: strings.Repeat("a", 64)}, nil
}
func TestDeletionProofRequiresOneOwnerAndAuthorizedWorkload(t *testing.T) {
	ca := testkit.CA(t)
	files := ca.Issue(t, "identity")
	repo := &proofRepository{owner: uuid.NewString(), workflow: uuid.NewString()}
	server := Server{Deletions: repo, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	api := httptest.NewUnstartedServer(server.Handler())
	tls, err := identitytls.Server(files)
	if err != nil {
		t.Fatal(err)
	}
	api.TLS = tls
	api.StartTLS()
	t.Cleanup(api.Close)
	for _, tc := range []struct {
		name, query, workload string
		status                int
		calls                 int32
	}{
		{"matching owner", "?owner=" + repo.owner, "media", 200, 1},
		{"missing owner", "", "media", 400, 0},
		{"duplicate owner", "?owner=" + repo.owner + "&owner=" + repo.owner, "media", 400, 0},
		{"malformed owner", "?owner=invalid", "media", 400, 0},
		{"nil owner", "?owner=" + uuid.Nil.String(), "media", 400, 0},
		{"foreign owner", "?owner=" + uuid.NewString(), "media", 404, 1},
		{"unrelated workload", "?owner=" + repo.owner, "web-bff", 403, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport, err := identitytls.Client(ca.Issue(t, tc.workload), "identity")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(transport)
			t.Cleanup(client.CloseIdleConnections)
			before := repo.calls.Load()
			response, err := client.Get(api.URL + "/internal/v1/account-deletions/" + repo.workflow + tc.query)
			if err != nil {
				t.Fatal(err)
			}
			if tc.status == 200 {
				var proof wire.DeleteProof
				if err := json.NewDecoder(response.Body).Decode(&proof); err != nil || proof.Command.OwnerID != repo.owner || proof.Command.WorkflowID != repo.workflow || len(proof.JournalReference) != 64 {
					_ = response.Body.Close()
					t.Fatal("invalid proof response", err)
				}
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode != tc.status || repo.calls.Load()-before != tc.calls {
				t.Fatalf("status=%d calls=%d", response.StatusCode, repo.calls.Load()-before)
			}
		})
	}
}
