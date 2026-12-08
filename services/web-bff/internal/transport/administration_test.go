package transport

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
)

func TestAccountAdministrationWaitsForIdentityWithoutSendingQuotaWork(t *testing.T) {
	for _, scenario := range []string{"success", "version conflict"} {
		t.Run(scenario, func(t *testing.T) {
			id, target := uuid.NewString(), uuid.NewString()
			var reads atomic.Int32
			server := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
				if owner != "identity" {
					t.Error("account command sent to another data owner")
					w.WriteHeader(503)
					return
				}
				out := wire.Admission{ID: id, State: "ACCEPTED", Command: wire.Command{ActorID: actorID, Action: "account.block", TargetID: target}}
				if r.Method == "POST" && r.URL.Path == "/internal/v1/admin/commands" {
					_ = json.NewEncoder(w).Encode(out)
					return
				}
				if r.Method == "GET" && r.URL.Path == "/internal/v1/admin/commands/"+id {
					reads.Add(1)
					out.State = "SUCCEEDED"
					out.Result, _ = json.Marshal(map[string]string{"id": target})
					if scenario == "version conflict" {
						out.State = "FAILED"
						out.Result = []byte(`{"code":"version_conflict"}`)
					}
					_ = json.NewEncoder(w).Encode(out)
					return
				}
				t.Error("unexpected administrative RPC", r.URL.Path)
				w.WriteHeader(503)
			})
			response := request(t, server, "PUT", "/api/v1/admin/users/"+target+"/block", `{"blocked":true,"reason":"Fixture"}`, http.Header{"If-Match": {`"admin-user:` + target + `:1"`}, "Idempotency-Key": {uuid.NewString()}})
			expected := 200
			if scenario == "version conflict" {
				expected = 412
			}
			requireStatus(t, response, expected)
			if reads.Load() != 1 {
				t.Fatal("Identity command result was not consulted")
			}
			if scenario == "success" && !strings.Contains(response.Body.String(), target) {
				t.Fatal("target result absent")
			}
		})
	}
}
