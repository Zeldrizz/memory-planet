package transport

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type workflowProofSpy struct {
	calls     atomic.Int64
	owner, id string
	corrupt   atomic.Bool
}

func (p *workflowProofSpy) Proof(_ context.Context, owner, id string) (wire.Proof, error) {
	p.calls.Add(1)
	if owner != p.owner || id != p.id {
		return wire.Proof{}, nil
	}
	result := wire.Proof{Workflow: wire.Workflow{ID: id, OwnerID: owner}}
	if p.corrupt.Load() {
		result.OwnerID = uuid.NewString()
	}
	return result, nil
}

func TestWorkflowProofRequiresOwnerBeforeRepositoryAndChecksMTLSWorkload(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	p := &workflowProofSpy{owner: owner, id: id}
	ca := testkit.CA(t)
	tls, err := identitytls.Server(ca.Issue(t, "archives"))
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer((Server{Proofs: p, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler())
	api.TLS = tls
	api.StartTLS()
	defer api.Close()
	for _, test := range []struct {
		name, query, role string
		status            int
		calls             int64
		corrupt           bool
	}{
		{"valid", "?owner_id=" + owner, "media", 200, 1, false},
		{"memories", "?owner_id=" + owner, "memories", 200, 1, false},
		{"missing", "", "media", 400, 0, false},
		{"empty", "?owner_id=", "media", 400, 0, false},
		{"duplicate", "?owner_id=" + owner + "&owner_id=" + owner, "media", 400, 0, false},
		{"malformed", "?owner_id=%zz", "media", 400, 0, false},
		{"zero", "?owner_id=" + uuid.Nil.String(), "media", 400, 0, false},
		{"wrong-workload", "?owner_id=" + owner, "web-bff", 403, 0, false},
		{"wrong-returned-owner", "?owner_id=" + owner, "media", 503, 1, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			configuration, err := identitytls.Client(ca.Issue(t, test.role), "archives")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(configuration)
			defer client.CloseIdleConnections()
			p.corrupt.Store(test.corrupt)
			before := p.calls.Load()
			request, err := http.NewRequestWithContext(t.Context(), "GET", api.URL+"/internal/v1/workflows/"+id+test.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != test.status || p.calls.Load()-before != test.calls {
				t.Fatal("owner/workload check did not precede repository", response.StatusCode, p.calls.Load()-before)
			}
		})
	}
}
