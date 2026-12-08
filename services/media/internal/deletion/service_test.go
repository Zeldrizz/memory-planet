package deletion

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type authorityStub struct{ status wire.AccountStatus }

func (a authorityStub) Status(context.Context, string) (wire.AccountStatus, error) {
	return a.status, nil
}

type repositoryStub struct {
	fenced   bool
	admitted *wire.DeleteProof
}

func (r *repositoryStub) FenceAccount(
	_ context.Context,
	c wire.DeleteCommand,
	_ wire.AccountStatus,
) (wire.DeleteReceipt, error) {
	r.fenced = true
	return wire.DeleteReceipt{
		WorkflowID:    c.WorkflowID,
		OwnerID:       c.OwnerID,
		Generation:    c.Generation,
		RecoveryEpoch: c.RecoveryEpoch,
		Participant:   "media",
		Fenced:        true,
	}, nil
}
func (r *repositoryStub) AdmitAccountCleanup(_ context.Context, p wire.DeleteProof) error {
	r.admitted = &p
	return nil
}

func TestDeletionRequiresCanonicalDurableProofAfterFence(t *testing.T) {
	for _, mode := range []string{"pending", "wrong_owner", "wrong_generation", "wrong_epoch", "wrong_workflow", "invalid_digest", "durable", "active"} {
		t.Run(mode, func(t *testing.T) {
			command := wire.DeleteCommand{
				WorkflowID:    uuid.NewString(),
				OwnerID:       uuid.NewString(),
				Generation:    2,
				RecoveryEpoch: uuid.NewString(),
			}
			repository := &repositoryStub{}
			status := wire.AccountStatus{ID: command.OwnerID, Generation: 2, Version: 2, State: "DELETING"}
			if mode == "active" {
				status.State = "ACTIVE"
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !repository.fenced {
					t.Error("network proof fetch before local fence")
				}
				if r.Method != "GET" || r.URL.Path != "/internal/v1/account-deletions/"+command.WorkflowID || r.URL.Query().Get("owner") != command.OwnerID {
					t.Error("unexpected proof request")
				}
				if mode == "pending" {
					w.WriteHeader(404)
					_, _ = w.Write([]byte(`{"code":"resource_not_found"}`))
					return
				}
				proof := wire.DeleteProof{Command: command, JournalReference: strings.Repeat("a", 64)}
				switch mode {
				case "wrong_owner":
					proof.Command.OwnerID = uuid.NewString()
				case "wrong_generation":
					proof.Command.Generation++
				case "wrong_epoch":
					proof.Command.RecoveryEpoch = uuid.NewString()
				case "wrong_workflow":
					proof.Command.WorkflowID = uuid.NewString()
				case "invalid_digest":
					proof.JournalReference = "claimed durable"
				}
				_ = json.NewEncoder(w).Encode(proof)
			}))
			defer server.Close()
			s := Service{
				Identity:   authorityStub{status},
				Authority:  servicehttp.RPC{HTTP: server.Client(), Endpoint: server.URL},
				Repository: repository,
				Epoch:      command.RecoveryEpoch,
			}
			receipt, err := s.Apply(context.Background(), command)
			switch mode {
			case "pending":
				if err != nil || !receipt.Fenced || receipt.Complete || repository.admitted != nil {
					t.Fatal(receipt, err)
				}
			case "durable":
				if err != nil || !receipt.Fenced || receipt.Complete || repository.admitted == nil {
					t.Fatal(receipt, err)
				}
			default:
				if fault.Code(err) != "state_conflict" || repository.admitted != nil {
					t.Fatal("unbound proof accepted", receipt, err)
				}
			}
			if mode == "active" && repository.fenced {
				t.Fatal("active account fenced")
			}
		})
	}
}
