package transport

import (
	"context"
	"crypto/tls"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	archive "memoryplanet/contracts/archives"
	attachments "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
)

type transferAuthority struct {
	actor    string
	statuses map[string]identity.AccountStatus
}

func (a transferAuthority) Authorize(context.Context, string, *tls.ConnectionState, string) (delegation.Claims, error) {
	return delegation.Claims{Subject: a.actor}, nil
}
func (a transferAuthority) Exchange(context.Context, string, string, string) (string, error) {
	return "actor-delegation", nil
}
func (a transferAuthority) Status(_ context.Context, id string) (identity.AccountStatus, error) {
	return a.statuses[id], nil
}

type transferPermission struct {
	proof uploads.Access
	err   error
}

func (p transferPermission) Access(_ context.Context, token, id, owner string, write bool) (uploads.Access, error) {
	return p.proof, p.err
}

type noOwnedImport struct{}

func (noOwnedImport) ImportWorkflow(context.Context, string, string) (*archive.Workflow, error) {
	return nil, fault.New("resource_not_found")
}

func TestCollaboratorTransfersUseAuthoritativeOwnerStatus(t *testing.T) {
	actor, owner, id := uuid.NewString(), uuid.NewString(), uuid.NewString()
	active := func(id string) identity.AccountStatus {
		return identity.AccountStatus{ID: id, State: "ACTIVE", Provisioned: true, Generation: 1, Version: 1}
	}
	for _, scenario := range []string{"allowed", "revoked", "owner-blocked", "actor-blocked", "wrong-upload", "immutable"} {
		t.Run(scenario, func(t *testing.T) {
			states := map[string]identity.AccountStatus{actor: active(actor), owner: active(owner)}
			proof := uploads.Access{Fence: attachments.Fence{OwnerID: owner, UploadID: id}, Mutable: true}
			var denied error
			switch scenario {
			case "revoked":
				denied = fault.New("resource_not_found")
			case "owner-blocked":
				status := states[owner]
				status.Blocked = true
				states[owner] = status
			case "actor-blocked":
				status := states[actor]
				status.Blocked = true
				states[actor] = status
			case "wrong-upload":
				proof.Fence.UploadID = uuid.NewString()
			case "immutable":
				proof.Mutable = false
			}
			server := Server{ImportRoutes: noOwnedImport{}, Authority: transferAuthority{actor: actor, statuses: states}, TransferAccess: transferPermission{proof: proof, err: denied}}
			request := httptest.NewRequest("POST", "/uploads/"+id+"?owner_id="+owner, nil)
			request.SetPathValue("id", id)
			request.Header.Set("Authorization", "Bearer actor-token")
			status, access, err := server.transferAuthorization(request, true)
			if scenario == "allowed" {
				if err != nil || status.ID != owner || access.Fence.OwnerID != owner {
					t.Fatal("upload was not scoped to storage owner", err)
				}
			} else if err == nil {
				t.Fatal("invalid collaborator transfer accepted")
			}
		})
	}
}
