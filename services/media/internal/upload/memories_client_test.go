package upload

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

func TestMemoryPreparationCarriesAndBindsOwnerHint(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	for _, test := range []struct {
		name, requestedOwner, requestedID, code string
		calls                                   int64
	}{
		{"valid", owner, id, "", 1},
		{"wrong-owner-reply", owner, id, "dependency_unavailable", 1},
		{"wrong-upload-reply", owner, id, "dependency_unavailable", 1},
		{"invalid-owner", "", id, "invalid_request", 0},
		{"invalid-id", owner, "not-an-id", "invalid_request", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "GET" || r.URL.Path != "/internal/v1/upload-sagas/"+id || r.URL.Query().Get("owner_id") != owner {
					t.Errorf("routing hint lost: %s %s", r.Method, r.URL)
				}
				var proof wire.Preparation
				proof.Fence.OwnerID = owner
				proof.Fence.UploadID = id
				if test.name == "wrong-owner-reply" {
					proof.Fence.OwnerID = uuid.NewString()
				}
				if test.name == "wrong-upload-reply" {
					proof.Fence.UploadID = uuid.NewString()
				}
				_ = json.NewEncoder(w).Encode(proof)
			}))
			defer api.Close()
			client := HTTPMemories{RPC: servicehttp.RPC{HTTP: api.Client(), Endpoint: api.URL}}
			proof, err := client.Preparation(t.Context(), test.requestedID, test.requestedOwner)
			if (err == nil) != (test.code == "") || (err != nil && fault.Code(err) != test.code) || calls.Load() != test.calls {
				t.Fatal(proof, err, calls.Load())
			}
			if err != nil && (proof.Fence.OwnerID != "" || proof.Fence.UploadID != "") {
				t.Fatal("mismatched proof escaped", proof)
			}
		})
	}
}
