package archiveio

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

func TestArchiveAuthorityBindsOwnerBeforeRequestAndValidatesReturnedPair(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	for _, outcome := range []string{"valid", "wrong-owner", "wrong-id", "failed-response", "missing-owner", "invalid-id"} {
		t.Run(outcome, func(t *testing.T) {
			var calls atomic.Int64
			peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "GET" || r.URL.Path != "/internal/v1/workflows/"+id || r.URL.Query().Get("owner_id") != owner {
					t.Error("workflow owner lost before HTTP request")
				}
				proof := wire.Proof{Workflow: wire.Workflow{ID: id, OwnerID: owner}}
				if outcome == "wrong-owner" {
					proof.OwnerID = uuid.NewString()
				}
				if outcome == "wrong-id" {
					proof.ID = uuid.NewString()
				}
				if outcome == "failed-response" {
					http.Error(w, "fixture unavailable", 503)
					return
				}
				_ = servicehttp.JSON(w, 200, proof)
			}))
			defer peer.Close()
			authority := HTTPAuthority{RPC: servicehttp.RPC{HTTP: peer.Client(), Endpoint: peer.URL}}
			selectedOwner, selectedID := owner, id
			if outcome == "missing-owner" {
				selectedOwner = ""
			}
			if outcome == "invalid-id" {
				selectedID = "not-a-workflow"
			}
			proof, err := authority.Proof(t.Context(), selectedID, selectedOwner)
			if outcome == "valid" {
				if err != nil || proof.ID != id || proof.OwnerID != owner {
					t.Fatal(proof, err)
				}
			} else {
				expected := "dependency_unavailable"
				if outcome == "missing-owner" || outcome == "invalid-id" {
					expected = "invalid_request"
				}
				if fault.Code(err) != expected || proof.ID != "" {
					t.Fatal("untrusted workflow proof escaped", proof, err)
				}
			}
			expectedCalls := int64(1)
			if outcome == "missing-owner" || outcome == "invalid-id" {
				expectedCalls = 0
			}
			if calls.Load() != expectedCalls {
				t.Fatal("invalid owner reached the authority", calls.Load())
			}
		})
	}
}
