package transport

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type proofOwners struct {
	calls  atomic.Int64
	status identity.AccountStatus
}

func (f *proofOwners) Status(context.Context, string) (identity.AccountStatus, error) {
	f.calls.Add(1)
	return f.status, nil
}

type uploadProofFixture struct {
	calls     atomic.Int64
	owner, id string
	result    uploads.Preparation
	t         *testing.T
}

func (f *uploadProofFixture) ProveUploadPreparation(_ context.Context, id string, status identity.AccountStatus) (uploads.Preparation, error) {
	f.calls.Add(1)
	if id != f.id || status.ID != f.owner || status.AuthVersion != 1 {
		f.t.Errorf("unbound proof request: id %s status %#v", id, status)
	}
	return f.result, nil
}

func TestUploadProofRequiresOwnerBeforeRepositoryAccess(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	for _, test := range []struct {
		name, query, workload   string
		want                    int
		statusCalls, proofCalls int64
	}{
		{"valid", "?owner_id=" + owner, "media", 200, 1, 1},
		{"missing", "", "media", 400, 0, 0},
		{"empty", "?owner_id=", "media", 400, 0, 0},
		{"duplicate", "?owner_id=" + owner + "&owner_id=" + owner, "media", 400, 0, 0},
		{"wrong-status-owner", "?owner_id=" + owner, "media", 503, 1, 0},
		{"wrong-proof-owner", "?owner_id=" + owner, "media", 503, 1, 1},
		{"wrong-workload", "?owner_id=" + owner, "web-bff", 403, 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			owners := &proofOwners{status: identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}}
			proof := &uploadProofFixture{owner: owner, id: id, t: t}
			proof.result.Fence.OwnerID = owner
			proof.result.Fence.UploadID = id
			proof.result.Input.Filename = "private-source-name"
			if test.name == "wrong-status-owner" {
				owners.status.ID = uuid.NewString()
			}
			if test.name == "wrong-proof-owner" {
				proof.result.Fence.OwnerID = uuid.NewString()
			}
			server := Server{Owners: owners, UploadProofs: proof, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			ca := testkit.CA(t)
			config, err := identitytls.Server(ca.Issue(t, "memories"))
			if err != nil {
				t.Fatal(err)
			}
			api := httptest.NewUnstartedServer(server.Handler())
			api.TLS = config
			api.StartTLS()
			defer api.Close()
			config, err = identitytls.Client(ca.Issue(t, test.workload), "memories")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(config)
			defer client.CloseIdleConnections()
			r, err := http.NewRequestWithContext(t.Context(), "GET", api.URL+"/internal/v1/upload-sagas/"+id+test.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := client.Do(r)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			raw, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != test.want || owners.calls.Load() != test.statusCalls || proof.calls.Load() != test.proofCalls {
				t.Fatal(response.StatusCode, string(raw), owners.calls.Load(), proof.calls.Load())
			}
			if response.StatusCode != 200 && strings.Contains(string(raw), "private-source-name") {
				t.Fatal("failed proof leaked private input", string(raw))
			}
		})
	}
}
