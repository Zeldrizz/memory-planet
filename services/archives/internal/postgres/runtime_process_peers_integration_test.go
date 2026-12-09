//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"memoryplanet/archives/internal/format"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

// These peers exercise real Archives processes and SQL with workload TLS.
// They do not stand in for the separate full-service, physical-S3 journey.
type archiveRuntimePeers struct {
	mu                           sync.Mutex
	sql                          testkit.SQLShardFixture
	api                          string
	proofHTTP                    *http.Client
	identity, memories, media    string
	category, memory, asset, pin string
	original                     []byte
	outputs                      map[string]wire.Output
	uploaded                     map[string][]byte
	callbacks                    int
}

func archiveRuntimeDependencies(t *testing.T, fixture testkit.SQLShardFixture, api string) *archiveRuntimePeers {
	t.Helper()
	peers := &archiveRuntimePeers{
		sql: fixture, api: api, proofHTTP: archiveProcessHTTP(t, "media"),
		category: uuid.NewString(), memory: uuid.NewString(), asset: uuid.NewString(), pin: uuid.NewString(),
		original: []byte("An original attachment streamed by the actual Archives worker.\n"),
		outputs:  map[string]wire.Output{}, uploaded: map[string][]byte{},
	}
	peers.identity = archiveProcessPeer(t, "identity", http.HandlerFunc(peers.account))
	peers.memories = archiveProcessPeer(t, "memories", http.HandlerFunc(peers.snapshot))
	peers.media = archiveProcessPeer(t, "media", http.HandlerFunc(peers.storage))
	return peers
}

func (p *archiveRuntimePeers) library() json.RawMessage {
	raw, _ := json.Marshal(format.Library{Categories: []format.LibraryNode{{Key: p.category, Name: "Private"}}, Tags: []format.LibraryNode{}, Collections: []format.LibraryNode{}})
	return raw
}

func (p *archiveRuntimePeers) account(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(r.URL.Path, "/")
	if r.Method != http.MethodGet || len(parts) != 6 || parts[3] != "accounts" || parts[5] != "status" {
		http.Error(w, "unexpected Identity operation", 500)
		return
	}
	_ = servicehttp.JSON(w, 200, archiveStatus(parts[4]))
}

// Reentrant proof checks pass through the actual API. FOR UPDATE NOWAIT on
// that workflow also proves that the worker released its owner row lock before
// calling a peer; a second process cannot borrow its connection or savepoint.
func (p *archiveRuntimePeers) proof(r *http.Request, binding wire.Workflow) bool {
	if binding.RecoveryEpoch != p.sql.Epoch || binding.ID == "" || binding.OwnerID == "" {
		return false
	}
	check, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var proof wire.Proof
	code, err := archiveProcessRequest(check, p.proofHTTP, p.api+"/internal/v1/workflows/"+binding.ID+"?owner_id="+binding.OwnerID, &proof)
	if err != nil || code != 200 || proof.Workflow != binding {
		return false
	}
	// The fixture uses the same deterministic owner hash. It never searches
	// private workflow IDs on an unrelated primary.
	dsn := p.ownerDSN(binding.OwnerID)
	if dsn == "" {
		return false
	}
	db, err := pgx.Connect(check, dsn)
	if err != nil {
		return false
	}
	defer db.Close(check)
	tx, err := db.Begin(check)
	if err != nil {
		return false
	}
	defer tx.Rollback(check)
	var id string
	if err := tx.QueryRow(check, `SELECT id::text FROM app.workflows WHERE owner_id=$1 AND id=$2 FOR UPDATE NOWAIT`, binding.OwnerID, binding.ID).Scan(&id); err != nil {
		return false
	}
	p.mu.Lock()
	p.callbacks++
	p.mu.Unlock()
	return true
}

func (p *archiveRuntimePeers) ownerDSN(owner string) string {
	// The same SDK hash and catalogue used by this fixture picks its primary.
	id, err := uuid.Parse(owner)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(id[:])
	index := 0
	if int(digest[0])*16+int(digest[1])/16 >= 2048 {
		index = 1
	}
	return p.sql.Nodes[index].AdminDSN
}

func (p *archiveRuntimePeers) snapshot(w http.ResponseWriter, r *http.Request) {
	var binding wire.Workflow
	raw, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil || json.Unmarshal(raw, &binding) != nil || !p.proof(r, binding) {
		http.Error(w, "workflow proof or SQL lock failed", 503)
		return
	}
	switch {
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/page"):
		item, _ := json.Marshal(format.Item{Key: p.memory, Version: 1, State: "DRAFT", Title: "Native archive export", Category: p.category, Tags: []string{}, Collections: []string{}, Files: []format.File{}})
		slot := wire.Slot{Kind: "ATTACHMENT", DisplayName: "Original", Caption: "Preserved content"}
		slot.Fence.OwnerID = binding.OwnerID
		slot.Fence.MemoryID = p.memory
		slot.Fence.AssetID = p.asset
		_ = servicehttp.JSON(w, 200, wire.SnapshotPage{Items: []wire.SnapshotItem{{Ordinal: 1, MemoryID: p.memory, Item: item, Slots: []wire.Slot{slot}}}})
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/inclusion"):
		_ = servicehttp.JSON(w, 200, wire.Inclusion{Allowed: true})
	case r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/close"):
		_ = servicehttp.JSON(w, 200, wire.CloseReceipt{Workflow: binding, Closed: true, Complete: true})
	case r.Method == "POST" && r.URL.Path == "/internal/v1/export-snapshots/"+binding.ID:
		_ = servicehttp.JSON(w, 200, wire.Snapshot{Workflow: binding, At: time.Now().UTC(), Revision: 1, Count: 1, Library: p.library()})
	default:
		http.Error(w, "unexpected Memories operation", 500)
	}
}

func (p *archiveRuntimePeers) storage(w http.ResponseWriter, r *http.Request) {
	if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/content") {
		parts := strings.Split(r.URL.Path, "/")
		if len(parts) != 8 || r.URL.Query().Get("owner_id") == "" {
			http.Error(w, "invalid stream placement", 400)
			return
		}
		workflowID := parts[4]
		p.mu.Lock()
		output, exists := p.outputs[workflowID]
		p.mu.Unlock()
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		digest := sha256.Sum256(raw)
		if !exists || output.ID != parts[6] || err != nil || int64(len(raw)) != output.Bytes || hex.EncodeToString(digest[:]) != output.SHA256 {
			http.Error(w, "stream integrity failed", 503)
			return
		}
		output.Ready = true
		p.mu.Lock()
		p.outputs[workflowID] = output
		p.uploaded[workflowID] = bytes.Clone(raw)
		p.mu.Unlock()
		_ = servicehttp.JSON(w, 200, output)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	var binding wire.Workflow
	if err != nil || json.Unmarshal(raw, &binding) != nil || !p.proof(r, binding) {
		http.Error(w, "workflow proof or SQL lock failed", 503)
		return
	}
	digest := sha256.Sum256(p.original)
	switch {
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/estimate"):
		_ = servicehttp.JSON(w, 200, wire.Estimate{Bytes: int64(len(p.original))})
	case r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/reservation"):
		var in wire.ReservationRequest
		if json.Unmarshal(raw, &in) != nil {
			http.Error(w, "invalid reservation", 400)
			return
		}
		_ = servicehttp.JSON(w, 200, wire.Reservation{Workflow: binding, Bytes: in.Bytes, State: "ACTIVE"})
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/sources"):
		_ = servicehttp.JSON(w, 200, wire.Source{PinID: p.pin, AssetID: p.asset, MemoryID: p.memory, Bytes: int64(len(p.original)), SHA256: hex.EncodeToString(digest[:]), MIME: "text/plain", Filename: "original.txt", SourceQuality: "ORIGINAL"})
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/source-content"):
		w.Header().Set("Content-Length", strconv.Itoa(len(p.original)))
		w.Header().Set("X-Content-SHA256", hex.EncodeToString(digest[:]))
		_, _ = w.Write(p.original)
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/outputs"):
		var in wire.OutputRequest
		if json.Unmarshal(raw, &in) != nil {
			http.Error(w, "invalid output", 400)
			return
		}
		p.mu.Lock()
		output, exists := p.outputs[binding.ID]
		if !exists {
			output = wire.Output{ID: uuid.NewString(), Bytes: in.Bytes, SHA256: in.SHA256}
			p.outputs[binding.ID] = output
		}
		p.mu.Unlock()
		_ = servicehttp.JSON(w, 200, output)
	case r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/retain"):
		_ = servicehttp.JSON(w, 200, wire.CloseReceipt{Workflow: binding, Complete: true})
	case r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/close"):
		_ = servicehttp.JSON(w, 200, wire.CloseReceipt{Workflow: binding, Closed: true, Complete: true})
	default:
		http.Error(w, "unexpected Media operation", 500)
	}
}
