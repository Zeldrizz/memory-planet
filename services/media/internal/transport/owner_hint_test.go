package transport

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	attachment "memoryplanet/contracts/attachments"
	upload "memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

func TestMediaOwnerHintIsCanonicalAndUnambiguous(t *testing.T) {
	actor, owner := uuid.NewString(), uuid.NewString()
	for _, test := range []struct {
		name, query, actor, want string
		valid                    bool
	}{
		{"own-default", "", actor, actor, true},
		{"explicit-owner", "?owner_id=" + owner, actor, owner, true},
		{"internal-explicit", "?owner_id=" + owner, "", owner, true},
		{"internal-missing", "", "", "", false},
		{"empty", "?owner_id=", actor, "", false},
		{"duplicate", "?owner_id=" + owner + "&owner_id=" + owner, actor, "", false},
		{"zero", "?owner_id=" + uuid.Nil.String(), actor, "", false},
		{"invalid", "?owner_id=unknown", actor, "", false},
		{"malformed-query", "?owner_id=%zz", actor, "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest("GET", "/files"+test.query, nil)
			got, err := requestOwner(request, test.actor)
			if (err == nil) != test.valid || got != test.want {
				t.Fatal(got, err)
			}
		})
	}
}

func TestMediaAccessClientsBindBothOwnerAndResource(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	for _, operation := range []string{"content", "transfer"} {
		for _, outcome := range []string{"valid", "wrong-owner", "wrong-resource", "failed-response", "invalid-owner"} {
			t.Run(operation+"/"+outcome, func(t *testing.T) {
				var calls atomic.Int64
				api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					if r.URL.Query().Get("owner_id") != owner || r.Header.Get("Authorization") != "Bearer delegated" {
						t.Error("owner or delegation lost", r.URL.Path)
					}
					fence := attachment.Fence{OwnerID: owner, AssetID: id, UploadID: id}
					if outcome == "wrong-owner" {
						fence.OwnerID = uuid.NewString()
					}
					if outcome == "wrong-resource" {
						fence.AssetID, fence.UploadID = uuid.NewString(), uuid.NewString()
					}
					if outcome == "failed-response" {
						w.WriteHeader(503)
					}
					if operation == "content" {
						if r.URL.Path != "/internal/v1/access/media:authorize" {
							t.Error("wrong content route", r.URL.Path)
						}
						_ = json.NewEncoder(w).Encode(attachment.Permission{Fence: fence})
					} else {
						if r.URL.Path != "/internal/v1/uploads/"+id+"/access" {
							t.Error("wrong transfer route", r.URL.Path)
						}
						_ = json.NewEncoder(w).Encode(upload.Access{Fence: fence})
					}
				}))
				defer api.Close()
				client := MemoryAccess{RPC: servicehttp.RPC{HTTP: api.Client(), Endpoint: api.URL}}
				selected := owner
				if outcome == "invalid-owner" {
					selected = ""
				}
				var returned string
				var err error
				if operation == "content" {
					proof, e := client.AuthorizeContent(t.Context(), "delegated", selected, id, "")
					returned, err = proof.Fence.OwnerID, e
				} else {
					proof, e := client.Access(t.Context(), "delegated", id, selected, true)
					returned, err = proof.Fence.OwnerID, e
				}
				if outcome == "valid" {
					if err != nil || returned != owner {
						t.Fatal(returned, err)
					}
				} else {
					code := "dependency_unavailable"
					if outcome == "invalid-owner" {
						code = "invalid_request"
					}
					if err == nil || fault.Code(err) != code || returned != "" {
						t.Fatal("untrusted proof escaped", returned, err)
					}
				}
				want := int64(1)
				if outcome == "invalid-owner" {
					want = 0
				}
				if calls.Load() != want {
					t.Fatal("unexpected RPC", calls.Load())
				}
			})
		}
	}
}
