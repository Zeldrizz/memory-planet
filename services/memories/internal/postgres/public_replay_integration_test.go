//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/attachments"
	economywire "memoryplanet/contracts/economy"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/economy"
	"memoryplanet/memories/internal/library"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/transport"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func publicMutation(t *testing.T, actor, scope string, input any, version string) memory.Command {
	t.Helper()
	frame, err := json.Marshal(struct {
		Body    any    `json:"body"`
		Version string `json:"version"`
	}{input, version})
	if err != nil {
		t.Fatal(err)
	}
	c := ownerMutation(actor, scope)
	c.PublicRequest, c.Hash = frame, security.Hash(string(frame))
	return c
}

type replayDelegation struct{}

func (replayDelegation) Exchange(context.Context, string, string, string) (string, error) {
	return "scoped-inspection", nil
}

func TestRoutedPublicReplays(t *testing.T) {
	f := memoryReadsFixtureFor(t, "mp_memories_replays")
	prepareCommandOwners(t, f)
	directory := commandAuthority(f)
	commands, err := postgres.NewRoutedCommands(f.router, access.Service{Directory: directory, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ownerSnapshot := func() access.Snapshot { return actorSnapshot(f, f.b) }
	t.Run("upload reuses accepted policy before validating new policy", func(t *testing.T) {
		id := f.records[f.b][0]
		input := nativeUploadInput()
		c := publicMutation(t, f.b, "POST /api/v1/memories/"+id+"/uploads", input, "")
		c.Key = "public-independent-policy"
		first, err := commands.StartUpload(ctx, ownerSnapshot(), f.b, c, id, input, 8192)
		if err != nil {
			t.Fatal(err)
		}
		for _, maximum := range []int64{64, 2048, 0} {
			replayed, err := commands.StartUpload(ctx, ownerSnapshot(), f.b, c, id, input, maximum)
			if err != nil || replayed.ID != first.ID || !replayed.Replayed {
				t.Fatal("accepted policy changed", maximum, replayed, err)
			}
		}
		changed := input
		changed.Bytes++
		conflict := publicMutation(t, f.b, c.Scope, changed, "")
		conflict.Key = c.Key
		if out, err := commands.StartUpload(ctx, ownerSnapshot(), f.b, conflict, id, changed, 8192); fault.Code(err) != "idempotency_conflict" || out.ID != "" {
			t.Fatal("different public input reused upload", out, err)
		}
		if out, found, err := commands.ReplayPublicCommand(ctx, ownerSnapshot(), f.a, c); fault.Code(err) != "idempotency_conflict" || !found || out.ID != "" {
			t.Fatal("owner rebound", out, found, err)
		}
	})
	t.Run("accepted upload recovery retains sealed policy", func(t *testing.T) {
		id := f.records[f.b][1]
		input := nativeUploadInput()
		album := ownerMutation(f.b, "fixture-album").Key
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collections(id,owner_id,title,share_with_friends,collaborative) VALUES($1,$2,'Recovery shared album',false,true)`, album, f.b); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collection_members(collection_id,user_id,role) VALUES($1,$2,'editor')`, album, f.actor); err != nil {
			t.Fatal(err)
		}
		if _, err := f.admins[1].Exec(ctx, `INSERT INTO app.collection_memories(collection_id,memory_id,owner_id,position) VALUES($1,$2,$3,1)`, album, id, f.b); err != nil {
			t.Fatal(err)
		}
		c := publicMutation(t, f.actor, "POST /api/v1/memories/"+id+"/uploads", input, "")
		rejectOwnerReceipt(t, f.admins[1], true)
		if out, err := commands.StartUpload(ctx, f.fresh(), f.b, c, id, input, 8192); err == nil || out.ID != "" {
			t.Fatal("target failure not injected", out, err)
		}
		rejectOwnerReceipt(t, f.admins[1], false)
		out, err := commands.StartUpload(ctx, f.fresh(), f.b, c, id, input, 64)
		if err != nil || !out.Replayed || out.ID == "" {
			t.Fatal("accepted payload was re-derived using smaller limit", out, err)
		}
	})
	attachments, err := postgres.NewRoutedAttachments(f.router)
	if err != nil {
		t.Fatal(err)
	}
	var inspections atomic.Int64
	var unavailable atomic.Bool
	physical := memoryPeer(t, "media", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inspections.Add(1)
		if unavailable.Load() {
			w.WriteHeader(503)
			return
		}
		_ = servicehttp.JSON(w, 200, wire.Inspection{Attempt: 1, OriginalAvailable: true, Metadata: json.RawMessage(`{"location":{"lon":69.3,"lat":41.3,"source":"EXIF_ACCEPTED"}}`)})
	}))
	client := requestHTTPClient(t, "web-bff")
	mediaClient := requestHTTPClientForRole(t, "memories", "media")
	api := routedRequestHTTP(t, f.router, directory, func(s *transport.Server) {
		s.Delegations = replayDelegation{}
		s.MediaRPC = servicehttp.RPC{HTTP: mediaClient, Endpoint: physical}
	})
	t.Run("metadata replay precedes source inspection and current generation", func(t *testing.T) {
		id := f.records[f.b][2]
		source := readyMaterial(t, f, attachments, f.b, id)
		version := fmt.Sprintf(`"memory:%s:%d"`, id, memoryVersion(t, f.admins[1], id))
		c := ownerMutation(f.b, "metadata-http")
		body := map[string]any{"asset_id": source.Fence.AssetID, "accept_location": true, "accept_time": false}
		headers := http.Header{"Idempotency-Key": []string{c.Key}, "If-Match": []string{version}}
		path := "/api/v1/memories/" + id + "/apply-metadata"
		first := publicMemoryHTTP(t, client, api.URL, f.b, "POST", path, body, headers)
		if first.status != 202 || inspections.Load() != 1 {
			t.Fatal(first.status, string(first.body), inspections.Load())
		}
		if _, err := commands.ReprocessMedia(ctx, ownerSnapshot(), f.b, ownerMutation(f.b, "POST /api/v1/media/"+source.Fence.AssetID+"/reprocess"), source.Fence.AssetID, materialVersion(t, f.admins[1], source.Fence.AssetID)); err != nil {
			t.Fatal(err)
		}
		unavailable.Store(true)
		replayed := publicMemoryHTTP(t, client, api.URL, f.b, "POST", path, body, headers)
		if replayed.status != 202 || inspections.Load() != 1 {
			t.Fatal("replay inspected changed/unavailable source", replayed.status, string(replayed.body), inspections.Load())
		}
		var firstOperation, replayedOperation map[string]any
		if json.Unmarshal(first.body, &firstOperation) != nil || json.Unmarshal(replayed.body, &replayedOperation) != nil || firstOperation["operation_id"] == nil || firstOperation["operation_id"] != replayedOperation["operation_id"] {
			t.Fatal("metadata replay changed privacy operation", string(first.body), string(replayed.body))
		}
		body["accept_time"] = true
		conflict := publicMemoryHTTP(t, client, api.URL, f.b, "POST", path, body, headers)
		if conflict.status != 409 || inspections.Load() != 1 {
			t.Fatal("changed public metadata input was accepted", conflict.status, inspections.Load())
		}
	})
	t.Run("economy replay reaches original coordinator without changed source inspection", func(t *testing.T) {
		id := f.records[f.b][3]
		source := readyMaterial(t, f, attachments, f.b, id)
		asset := source.Fence.AssetID
		version := materialVersion(t, f.admins[1], asset)
		tag := fmt.Sprintf(`"media:%s:%d"`, asset, version)
		input := struct {
			VariantID string `json:"variant_id"`
			Confirm   bool   `json:"accept_original_deletion"`
		}{source.Descriptor.Variants[0].ID, true}
		path := "/api/v1/media/" + asset + "/economy"
		c := publicMutation(t, f.b, "POST "+path, input, tag)
		admission, err := commands.AdmitEconomyCommand(ctx, ownerSnapshot(), f.b, c, asset, version, input.VariantID, false)
		if err != nil || admission.ID == "" {
			t.Fatal(admission, err)
		}
		records, err := postgres.NewRoutedEconomy(f.router, directory)
		if err != nil {
			t.Fatal(err)
		}
		retained, err := records.EconomyCommand(ctx, f.b, admission.ID)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(retained)
		if err != nil {
			t.Fatal(err)
		}
		// A committed physical refusal releases the logical reservation. Its
		// public retry must still return that refusal after reprocessing starts.
		if err := records.AcknowledgeEconomyCommand(ctx, f.b, economywire.Receipt{ID: admission.ID, AdmissionHash: privacy.HexHash(raw), ErrorCode: "state_conflict"}); err != nil {
			t.Fatal(err)
		}
		if _, err = commands.ReprocessMedia(ctx, ownerSnapshot(), f.b, ownerMutation(f.b, "POST /api/v1/media/"+asset+"/reprocess"), asset, materialVersion(t, f.admins[1], asset)); err != nil {
			t.Fatal(err)
		}
		before := inspections.Load()
		var selected atomic.Int64
		coordinatorAPI := routedRequestHTTP(t, f.router, directory, func(s *transport.Server) {
			s.Delegations = replayDelegation{}
			s.MediaRPC = servicehttp.RPC{HTTP: mediaClient, Endpoint: physical}
			s.EconomyRecords = records
			s.EconomyCoordinator = func(owner string) (transport.EconomyCoordinator, error) {
				if owner != f.b {
					t.Error("economy coordinator rebound owner", owner)
				}
				selected.Add(1)
				port, err := records.ForOwner(owner)
				if err != nil {
					return nil, err
				}
				return economy.Coordinator{Repository: port, Media: s.MediaRPC}, nil
			}
		})
		response := publicMemoryHTTP(t, client, coordinatorAPI.URL, f.b, "POST", path, input, http.Header{"Idempotency-Key": []string{c.Key}, "If-Match": []string{tag}})
		if response.status != 409 || selected.Load() != 1 || inspections.Load() != before {
			t.Fatal("old admission was re-derived before coordinator", response.status, string(response.body), selected.Load(), inspections.Load())
		}
	})
	t.Run("partial album edit replays before re-deriving omitted fields", func(t *testing.T) {
		created, err := commands.CreateLibrary(ctx, ownerSnapshot(), f.b, ownerMutation(f.b, "POST /api/v1/collections"), library.Collection, library.Input{Title: "Public retry album", CategoryID: f.categories[f.b]})
		if err != nil {
			t.Fatal(err)
		}
		path := "/api/v1/collections/" + created.ID
		key := ownerMutation(f.b, "PATCH "+path).Key
		headers := http.Header{"Idempotency-Key": []string{key}, "If-Match": []string{fmt.Sprintf(`"collection:%s:1"`, created.ID)}}
		body := map[string]string{"title": "Accepted title"}
		first := publicMemoryHTTP(t, client, api.URL, f.b, "PATCH", path, body, headers)
		if first.status != 200 {
			t.Fatal(first.status, string(first.body))
		}
		other := publicMemoryHTTP(t, client, api.URL, f.b, "PATCH", path, map[string]string{"description": "Later edit"}, http.Header{"Idempotency-Key": []string{key + "-other"}, "If-Match": []string{first.headers.Get("ETag")}})
		if other.status != 200 {
			t.Fatal(other.status, string(other.body))
		}
		replayed := publicMemoryHTTP(t, client, api.URL, f.b, "PATCH", path, body, headers)
		if replayed.status != 200 || !strings.Contains(string(replayed.body), "Later edit") {
			t.Fatal("replay overwrote later values", replayed.status, string(replayed.body))
		}
		body["title"] = "Different input"
		if changed := publicMemoryHTTP(t, client, api.URL, f.b, "PATCH", path, body, headers); changed.status != 409 {
			t.Fatal("different album input reused key", changed.status, string(changed.body))
		}
	})
}

func requestHTTPClientForRole(t *testing.T, role, peer string) *http.Client {
	t.Helper()
	config, err := identitytls.Client(indexTLSFiles(role), peer)
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(config)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func TestPublicReplayWithUnrelatedPausedPrimary(t *testing.T) {
	f := testkit.SQLShards(t, "mp_memories_replays")
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	_, router := memoryReadRouter(t, f, 1)
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true}
	snapshot := access.Snapshot{Actor: owner, CheckedAt: time.Now(), Statuses: []identity.AccountStatus{status}}
	commands, err := postgres.NewRoutedCommands(router, access.Service{Directory: &commandDirectory{statuses: map[string]identity.AccountStatus{owner: status}}, Relations: noCommandRelations{}}, memoryReadKeys())
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(t.Context(), f.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var scope string
	if err := db.QueryRow(t.Context(), `SELECT route_scope FROM app.owner_commands WHERE actor_id=$1 AND key_hash=$2`, owner, security.Hash("public-independent-policy")).Scan(&scope); err != nil {
		t.Fatal(err)
	}
	id := strings.TrimSuffix(strings.TrimPrefix(scope, "POST /api/v1/memories/"), "/uploads")
	input := nativeUploadInput()
	c := publicMutation(t, owner, scope, input, "")
	c.Key = "public-independent-policy"
	out, err := commands.StartUpload(t.Context(), snapshot, owner, c, id, input, 64)
	if err != nil || !out.Replayed || out.ID == "" {
		t.Fatal("healthy owner replay depended on A or new policy", out, err)
	}
}
