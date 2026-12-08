package quota_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/media/internal/quota"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type quotaRepository struct{ calls int }

func (s *quotaRepository) ApplyQuota(_ context.Context, in wire.Admission, _ *identity.AccountStatus) (wire.Receipt, error) {
	s.calls++
	return wire.Receipt{CommandID: in.ID, BindingHash: in.BindingHash}, nil
}

type identityStatus struct {
	calls  int
	target string
}

func (s *identityStatus) Status(context.Context, string) (identity.AccountStatus, error) {
	s.calls++
	return identity.AccountStatus{ID: s.target, State: "ACTIVE"}, nil
}

func TestQuotaReferenceRequiresAuthorAndImmutableAuthorityBinding(t *testing.T) {
	ca := testkit.CA(t)
	actor, id, target := uuid.NewString(), uuid.NewString(), uuid.NewString()
	hash := bytes.Repeat([]byte{1}, 32)
	for _, scenario := range []string{"valid", "completed replay", "missing author", "foreign author", "noncanonical author", "wrong hash", "wrong ID", "wrong action", "missing reference author", "wrong target"} {
		t.Run(scenario, func(t *testing.T) {
			in := wire.Admission{ID: id, BindingHash: hash, State: "ACCEPTED", Command: wire.Command{ActorID: actor, Action: "quota.override", TargetID: target}}
			ref := wire.CommandReference{ActorID: actor, ID: id, BindingHash: hash}
			status := &identityStatus{target: target}
			repo := &quotaRepository{}
			expected := ""
			switch scenario {
			case "completed replay":
				in.State = "SUCCEEDED"
			case "missing author":
				in.Command.ActorID = ""
				expected = "idempotency_conflict"
			case "foreign author":
				in.Command.ActorID = uuid.NewString()
				expected = "idempotency_conflict"
			case "wrong hash":
				in.BindingHash = bytes.Repeat([]byte{2}, 32)
				expected = "idempotency_conflict"
			case "wrong ID":
				in.ID = uuid.NewString()
				expected = "idempotency_conflict"
			case "wrong action":
				in.Command.Action = "account.block"
				expected = "operation_not_allowed"
			case "missing reference author":
				ref.ActorID = ""
				expected = "invalid_request"
			case "noncanonical author":
				ref.ActorID = "{" + actor + "}"
				expected = "invalid_request"
			case "wrong target":
				status.target = uuid.NewString()
				expected = "dependency_unavailable"
			}
			var requests atomic.Int32
			api := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.Method != "GET" || r.URL.Path != "/internal/v1/admin/commands/"+id || r.URL.Query().Get("actor") != actor || len(r.URL.Query()["actor"]) != 1 {
					t.Error("missing verified placement in authority request")
					w.WriteHeader(400)
					return
				}
				_ = servicehttp.JSON(w, 200, in)
			}))
			var err error
			api.TLS, err = identitytls.Server(ca.Issue(t, "identity"))
			if err != nil {
				t.Fatal(err)
			}
			api.StartTLS()
			t.Cleanup(api.Close)
			tls, err := identitytls.Client(ca.Issue(t, "media"), "identity")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(tls)
			t.Cleanup(client.CloseIdleConnections)
			service := quota.Service{Identity: status, Repository: repo, Authority: servicehttp.RPC{HTTP: client, Endpoint: api.URL}}
			out, err := service.Apply(context.Background(), ref)
			wantCalls := 1
			if expected != "" {
				wantCalls = 0
			}
			if expected == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if fault.Code(err) != expected {
				t.Fatalf("error=%v expected=%s", err, expected)
			}
			if repo.calls != wantCalls {
				t.Fatalf("applications=%d expected=%d", repo.calls, wantCalls)
			}
			if expected != "" && (out.CommandID != "" || out.BindingHash != nil) {
				t.Fatal("partial result on error")
			}
			wantRequests := int32(1)
			if expected == "invalid_request" {
				wantRequests = 0
			}
			if requests.Load() != wantRequests {
				t.Fatal("invalid reference reached authority", requests.Load())
			}
		})
	}
}
