package transport

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/attachments"
	economywire "memoryplanet/contracts/economy"
	"memoryplanet/memories/internal/attachment"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type actionOwnerFixture struct {
	owner              string
	result             wire.Action
	err                error
	reads, acks, binds atomic.Int64
}

func (f *actionOwnerFixture) ForOwner(owner string) (attachment.Actions, error) {
	f.binds.Add(1)
	if owner != f.owner {
		return nil, fault.New("dependency_unavailable")
	}
	return f, nil
}
func (f *actionOwnerFixture) AttachmentAction(context.Context, string) (wire.Action, error) {
	f.reads.Add(1)
	return f.result, f.err
}
func (f *actionOwnerFixture) AcknowledgeAttachmentAction(context.Context, wire.ActionReceipt) error {
	f.acks.Add(1)
	return f.err
}

type economyOwnerFixture struct {
	EconomyRecords
	owner string
	port  *economyReadFixture
	binds atomic.Int64
}

func (f *economyOwnerFixture) ForOwner(owner string) (economy.Repository, error) {
	f.binds.Add(1)
	if owner != f.owner {
		return nil, fault.New("dependency_unavailable")
	}
	return f.port, nil
}

type economyReadFixture struct {
	economy.Repository
	result economywire.Admission
	err    error
	reads  atomic.Int64
}

func (f *economyReadFixture) EconomyCommand(context.Context, string) (economywire.Admission, error) {
	f.reads.Add(1)
	return f.result, f.err
}

func ownerReadHTTP(t *testing.T, server Server, workload string) (string, *http.Client) {
	t.Helper()
	server.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	ca := testkit.CA(t)
	config, err := identitytls.Server(ca.Issue(t, "memories"))
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(server.Handler())
	api.TLS = config
	api.StartTLS()
	t.Cleanup(api.Close)
	config, err = identitytls.Client(ca.Issue(t, workload), "memories")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(config)
	t.Cleanup(client.CloseIdleConnections)
	return api.URL, client
}

func TestInternalRecordsBindOwnerBeforeReadAndVerifyReply(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	for _, kind := range []string{"attachment-actions", "economy-commands"} {
		for _, test := range []struct {
			name, query, workload string
			status                int
			calls                 int64
		}{
			{"valid", "?owner_id=" + owner, "media", 200, 1},
			{"missing", "", "media", 400, 0},
			{"empty", "?owner_id=", "media", 400, 0},
			{"duplicate", "?owner_id=" + owner + "&owner_id=" + owner, "media", 400, 0},
			{"wrong-owner-reply", "?owner_id=" + owner, "media", 503, 1},
			{"wrong-id-reply", "?owner_id=" + owner, "media", 503, 1},
			{"unavailable", "?owner_id=" + owner, "media", 503, 1},
			{"wrong-workload", "?owner_id=" + owner, "web-bff", 403, 0},
		} {
			t.Run(kind+"/"+test.name, func(t *testing.T) {
				action := &actionOwnerFixture{owner: owner, result: wire.Action{ID: id, Kind: "DETACH", Fence: wire.Fence{
					OwnerID: owner, AssetID: uuid.NewString(), MemoryID: uuid.NewString(), UploadID: uuid.NewString(), RecoveryEpoch: uuid.NewString(),
					OwnerGeneration: 1, MemoryGeneration: 1, AssetGeneration: 1,
				}}}
				economy := &economyOwnerFixture{owner: owner, port: &economyReadFixture{result: economywire.Admission{ID: id, Fence: wire.Fence{OwnerID: owner}}}}
				if test.name == "wrong-owner-reply" {
					action.result.Fence.OwnerID, economy.port.result.Fence.OwnerID = uuid.NewString(), uuid.NewString()
				}
				if test.name == "wrong-id-reply" {
					action.result.ID, economy.port.result.ID = uuid.NewString(), uuid.NewString()
				}
				if test.name == "unavailable" {
					action.err, economy.port.err = fault.New("dependency_unavailable"), fault.New("dependency_unavailable")
				}
				base, client := ownerReadHTTP(t, Server{Actions: action, EconomyRecords: economy}, test.workload)
				request, err := http.NewRequestWithContext(t.Context(), "GET", base+"/internal/v1/"+kind+"/"+id+test.query, nil)
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("Content-Type", "application/json")
				response, err := client.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				raw, err := io.ReadAll(io.LimitReader(response.Body, 64<<10))
				if err != nil {
					t.Fatal(err)
				}
				reads, binds := action.reads.Load(), action.binds.Load()
				if kind == "economy-commands" {
					reads, binds = economy.port.reads.Load(), economy.binds.Load()
				}
				if response.StatusCode != test.status || reads != test.calls || binds != test.calls {
					t.Fatal(response.StatusCode, string(raw), reads, binds)
				}
				if test.status != 200 && (strings.Contains(string(raw), owner) || strings.Contains(string(raw), id)) {
					t.Fatal("denied response exposed a private record", string(raw))
				}
			})
		}
	}
}

func TestActionReceiptBindsExplicitOwnerBeforeAcknowledgement(t *testing.T) {
	owner, id := uuid.NewString(), uuid.NewString()
	for _, query := range []string{"?owner_id=" + owner, "", "?owner_id=", "?owner_id=" + owner + "&owner_id=" + owner} {
		t.Run(query, func(t *testing.T) {
			repository := &actionOwnerFixture{owner: owner}
			base, client := ownerReadHTTP(t, Server{Actions: repository}, "media")
			raw, err := json.Marshal(wire.ActionReceipt{ID: id, ActionHash: strings.Repeat("a", 64), State: "COMPLETE"})
			if err != nil {
				t.Fatal(err)
			}
			request, err := http.NewRequestWithContext(t.Context(), "PUT", base+"/internal/v1/attachment-actions/"+id+"/receipt"+query, strings.NewReader(string(raw)))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/json")
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			status, calls := 400, int64(0)
			if query == "?owner_id="+owner {
				status, calls = 204, 1
			}
			if response.StatusCode != status || repository.binds.Load() != calls || repository.acks.Load() != calls {
				t.Fatal(response.StatusCode, repository.binds.Load(), repository.acks.Load())
			}
		})
	}
}
