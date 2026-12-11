//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	attachmentwire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	privacy "memoryplanet/contracts/privacy"
	uploadwire "memoryplanet/contracts/uploads"
	"memoryplanet/memories/internal/config"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

// The actual API and worker binaries run here. Identity's live endpoints, Media
// physical work and the journal are controlled mTLS peers; no S3 deletion or
// dual-region journal durability is inferred from their acknowledgements.
type memoryProcessPeers struct {
	identityURL, mediaURL, journalURL, archivesURL, discoveryURL string
	key                                                          ed25519.PrivateKey
	statuses                                                     map[string]identity.AccountStatus
	checks                                                       atomic.Int64
	mu                                                           sync.Mutex
	preparations                                                 map[string]uploadwire.Preparation
	api                                                          string
	mediaClient                                                  *http.Client
}

func memoryPeer(t *testing.T, role string, handler http.Handler) string {
	t.Helper()
	tlsConfig, err := identitytls.Server(indexTLSFiles(role))
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(identitytls.Permit(handler, "memories"))
	api.TLS = tlsConfig
	api.StartTLS()
	t.Cleanup(api.Close)
	return api.URL
}
func memoryProcessAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}
func memoryProcessCatalogue(t *testing.T, fixture testkit.SQLShardFixture) string {
	t.Helper()
	directory := t.TempDir()
	spec := shards.Spec{Format: 1, Service: "memories", MapVersion: 1, RecoveryEpoch: fixture.Epoch, Shards: []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}}, Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	for i, node := range fixture.Nodes {
		if err := os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(node.RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "catalog.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func memoryProcessKeys(t *testing.T) string {
	t.Helper()
	raw, err := json.Marshal(config.Keys{Cursor: memoryReadKeys(), Journal: memoryReadKeys()})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "keys.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

type memoryProcessLog struct {
	mu   sync.Mutex
	data []byte
}

func (b *memoryProcessLog) Write(input []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data = append(b.data, input...)
	if len(b.data) > 64<<10 {
		b.data = b.data[len(b.data)-(64<<10):]
	}
	return len(input), nil
}
func (b *memoryProcessLog) String() string { b.mu.Lock(); defer b.mu.Unlock(); return string(b.data) }
func startMemoryProcess(t *testing.T, env map[string]string, args ...string) (*memoryProcessLog, <-chan error) {
	t.Helper()
	binary := os.Getenv("MP_TEST_MEMORIES_BINARY")
	if binary == "" {
		t.Skip("actual Memories binary fixture required")
	}
	command := exec.Command(binary, args...)
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "MP_") {
			command.Env = append(command.Env, value)
		}
	}
	for key, value := range env {
		command.Env = append(command.Env, key+"="+value)
	}
	log := &memoryProcessLog{}
	command.Stdout = log
	command.Stderr = log
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait(); close(done) }()
	t.Cleanup(func() {
		select {
		case <-done:
			return
		default:
		}
		_ = command.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Error("Memories process did not stop cleanly", err, log.String())
			}
		case <-time.After(12 * time.Second):
			_ = command.Process.Kill()
			t.Error("Memories process did not stop", log.String())
		}
	})
	return log, done
}
func memoryProcessEventually(t *testing.T, timeout time.Duration, check func() bool, logs ...*memoryProcessLog) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-tick.C:
		case <-deadline.C:
			for _, log := range logs {
				t.Log(log.String())
			}
			t.Fatal("actual Memories process did not complete the expected state")
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
}
func newMemoryProcessPeers(t *testing.T, statuses map[string]identity.AccountStatus) *memoryProcessPeers {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p := &memoryProcessPeers{key: key, statuses: statuses, preparations: map[string]uploadwire.Preparation{}, mediaClient: requestHTTPClient(t, "media")}
	p.identityURL = memoryPeer(t, "identity", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && r.URL.Path == "/internal/v1/keys":
			_ = servicehttp.JSON(w, 200, map[string]any{"keys": []map[string]string{{"kty": "OKP", "crv": "Ed25519", "use": "sig", "alg": "EdDSA", "kid": "process", "x": base64.RawURLEncoding.EncodeToString(pub)}}})
		case r.Method == "POST" && r.URL.Path == "/internal/v1/sessions/check":
			var status identity.SessionStatus
			if json.NewDecoder(r.Body).Decode(&status) != nil || p.statuses[status.UserID].State != "ACTIVE" || status.AuthVersion != 1 {
				http.Error(w, "session unavailable", 401)
				return
			}
			p.checks.Add(1)
			w.WriteHeader(204)
		case r.Method == "POST" && r.URL.Path == "/internal/v1/subjects/status:batch":
			var input identity.IDsRequest
			if json.NewDecoder(r.Body).Decode(&input) != nil {
				w.WriteHeader(400)
				return
			}
			out := identity.StatusBatch{}
			for _, id := range input.IDs {
				status, ok := p.statuses[id]
				if !ok {
					_ = servicehttp.JSON(w, 503, map[string]string{"code": "dependency_unavailable"})
					return
				}
				out.Items = append(out.Items, status)
			}
			_ = servicehttp.JSON(w, 200, out)
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/internal/v1/accounts/"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/v1/accounts/"), "/status")
			status, ok := p.statuses[id]
			if !ok {
				w.WriteHeader(404)
				return
			}
			_ = servicehttp.JSON(w, 200, status)
		default:
			w.WriteHeader(404)
		}
	}))
	p.mediaURL = memoryPeer(t, "media", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/internal/v1/uploads/"):
			var input uploadwire.Preparation
			if json.NewDecoder(r.Body).Decode(&input) != nil {
				w.WriteHeader(400)
				return
			}
			p.mu.Lock()
			api := p.api
			p.mu.Unlock()
			var proof uploadwire.Preparation
			err := (servicehttp.RPC{HTTP: p.mediaClient, Endpoint: api}).Call(r.Context(), "GET", "/internal/v1/upload-sagas/"+input.Fence.UploadID+"?owner_id="+input.Fence.OwnerID, "", nil, &proof)
			a, _ := json.Marshal(proof)
			b, _ := json.Marshal(input)
			if err != nil || !bytes.Equal(a, b) {
				_ = servicehttp.JSON(w, 503, map[string]string{"code": "dependency_unavailable"})
				return
			}
			p.mu.Lock()
			p.preparations[input.Fence.UploadID] = input
			p.mu.Unlock()
			_ = servicehttp.JSON(w, 200, uploadwire.Prepared{Fence: input.Fence, RequestHash: input.RequestHash})
		case r.Method == "POST" && strings.HasPrefix(r.URL.Path, "/internal/v1/prepared-uploads/"):
			id := strings.TrimPrefix(r.URL.Path, "/internal/v1/prepared-uploads/")
			var owner map[string]string
			if json.NewDecoder(r.Body).Decode(&owner) != nil {
				w.WriteHeader(400)
				return
			}
			p.mu.Lock()
			input, ok := p.preparations[id]
			p.mu.Unlock()
			if !ok || owner["owner_id"] != input.Fence.OwnerID {
				w.WriteHeader(404)
				return
			}
			_ = servicehttp.JSON(w, 200, uploadwire.Public{ID: id, Purpose: "MEMORY", AssetID: input.Fence.AssetID, MemoryID: input.Fence.MemoryID, State: "INITIALIZING", Bytes: input.Input.Bytes, SHA256: input.Input.SHA256, Kind: input.Kind, Filename: input.Input.Filename, PartSize: 8 << 20, PartCount: 1, ExpiresAt: time.Now().Add(time.Hour), Parts: []uploadwire.Part{}})
		case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/internal/v1/attachment-actions/"):
			var action attachmentwire.Action
			if json.NewDecoder(r.Body).Decode(&action) != nil || !action.Valid() {
				w.WriteHeader(400)
				return
			}
			p.mu.Lock()
			api := p.api
			p.mu.Unlock()
			var proof attachmentwire.Action
			err := (servicehttp.RPC{HTTP: p.mediaClient, Endpoint: api}).Call(r.Context(), "GET", "/internal/v1/attachment-actions/"+action.ID+"?owner_id="+action.Fence.OwnerID, "", nil, &proof)
			if err != nil || proof != action {
				_ = servicehttp.JSON(w, 503, map[string]string{"code": "dependency_unavailable"})
				return
			}
			raw, _ := json.Marshal(action)
			_ = servicehttp.JSON(w, 200, attachmentwire.ActionReceipt{ID: action.ID, ActionHash: privacy.HexHash(raw), State: "COMPLETE"})
		default:
			w.WriteHeader(404)
		}
	}))
	p.journalURL = memoryPeer(t, "privacy-journal", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
		var envelope privacy.Envelope
		if err != nil || json.Unmarshal(raw, &envelope) != nil || envelope.Validate() != nil {
			w.WriteHeader(400)
			return
		}
		_ = servicehttp.JSON(w, 200, privacy.Receipt{ID: envelope.ID, Reference: privacy.HexHash(raw)})
	}))
	p.archivesURL = memoryPeer(t, "archives", http.NotFoundHandler())
	p.discoveryURL = memoryPeer(t, "discovery", http.NotFoundHandler())
	return p
}
func (p *memoryProcessPeers) token(t *testing.T, owner string) string {
	t.Helper()
	now := time.Now()
	claims := delegation.Claims{RegisteredClaims: jwt.RegisteredClaims{Issuer: delegation.Issuer, Subject: owner, Audience: jwt.ClaimStrings{"memories"}, ID: uuid.NewString(), IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(25 * time.Second))}, SessionID: uuid.NewSHA1(uuid.MustParse(owner), []byte("process-session")).String(), AuthVersion: 1, Caller: identitytls.URI("web-bff"), Scope: "memory:user-command", Depth: 1}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
	token.Header["kid"] = "process"
	raw, err := token.SignedString(p.key)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func runMemoryAPI(t *testing.T, fixture testkit.SQLShardFixture, peers *memoryProcessPeers, keys string) (string, *memoryProcessLog, map[string]string) {
	t.Helper()
	address := memoryProcessAddress(t)
	tlsFiles := indexTLSFiles("memories")
	env := map[string]string{"MP_SHARD_CATALOG_FILE": memoryProcessCatalogue(t, fixture), "MP_RECOVERY_EPOCH": fixture.Epoch, "MP_KEYS_FILE": keys, "MP_LISTEN": address, "MP_DIAGNOSTICS_ADDR": memoryProcessAddress(t), "MP_TLS_CERT_FILE": tlsFiles.Certificate, "MP_TLS_KEY_FILE": tlsFiles.Key, "MP_TLS_CA_FILE": tlsFiles.CA, "MP_IDENTITY_URL": peers.identityURL, "MP_MEDIA_URL": peers.mediaURL, "MP_ARCHIVES_URL": peers.archivesURL, "MP_DISCOVERY_URL": peers.discoveryURL, "MP_JOURNAL_URL": peers.journalURL, "MP_NATS_URL": os.Getenv("MP_TEST_NATS_URL"), "MP_DATABASE_MAX_CONNS_PER_SHARD": "1"}
	peers.mu.Lock()
	peers.api = "https://" + address
	peers.mu.Unlock()
	apiLog, apiDone := startMemoryProcess(t, env)
	client := requestHTTPClient(t, "web-bff")
	memoryProcessEventually(t, 5*time.Second, func() bool {
		select {
		case err := <-apiDone:
			t.Fatalf("actual Memories API stopped: %v %s", err, apiLog.String())
		default:
		}
		r, err := http.NewRequestWithContext(t.Context(), "GET", "https://"+address+"/health/live", nil)
		if err != nil {
			return false
		}
		response, err := client.Do(r)
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == 204
	}, apiLog)
	return "https://" + address, apiLog, env
}

func runMemoryProcesses(t *testing.T, fixture testkit.SQLShardFixture, peers *memoryProcessPeers) (string, *memoryProcessLog, *memoryProcessLog) {
	t.Helper()
	api, apiLog, env := runMemoryAPI(t, fixture, peers, memoryProcessKeys(t))
	env["MP_DIAGNOSTICS_ADDR"] = memoryProcessAddress(t)
	workerLog, _ := startMemoryProcess(t, env, "worker")
	return api, apiLog, workerLog
}

// Broker topology is an operator prerequisite, not a runtime permission. Each
// process test establishes it itself instead of relying on another test's order.
func memoryProcessEvents(t *testing.T, epoch string) jetstream.Consumer {
	t.Helper()
	transport, err := identitytls.Client(indexTLSFiles("operator"), "nats")
	if err != nil {
		t.Fatal(err)
	}
	connection, js, err := events.Connect(testkit.Endpoint(t, "MP_TEST_NATS_URL", "tls").String(), nats.Secure(transport), nats.CustomInboxPrefix("_INBOX.operator"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(connection.Close)
	if err = events.ConfigureApplication(t.Context(), js, epoch, events.StreamPolicy{Replicas: 1, MaxBytes: 128 << 20}); err != nil {
		t.Fatal(err)
	}
	name := "memories_process_" + uuid.NewString()
	consumer, err := js.CreateConsumer(t.Context(), events.StreamName(epoch), jetstream.ConsumerConfig{
		Name: name, Durable: name, FilterSubject: "mp." + epoch + ".memories.owner.changed.v1",
		DeliverPolicy: jetstream.DeliverNewPolicy, AckPolicy: jetstream.AckExplicitPolicy,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := js.DeleteConsumer(ctx, events.StreamName(epoch), name); err != nil {
			t.Error("could not remove process consumer", err)
		}
	})
	return consumer
}

func exerciseMemoryProcesses(t *testing.T, fixture testkit.SQLShardFixture, directory map[string]identity.AccountStatus, owner string) {
	t.Helper()
	consumer := memoryProcessEvents(t, fixture.Epoch)
	peers := newMemoryProcessPeers(t, directory)
	api, apiLog, workerLog := runMemoryProcesses(t, fixture, peers)
	client := requestHTTPClient(t, "web-bff")
	call := func(method, path string, input any, headers http.Header) requestHTTPResponse {
		return publicMemoryHTTP(t, client, api, peers.token(t, owner), method, path, input, headers)
	}
	// Setup requests can collide with the worker's single-connection pool
	// budget. Preserve their keys on retries and exercise the intentional
	// acknowledgement failure below with exactly one request.
	setup := func(method, path string, input any, headers http.Header) requestHTTPResponse {
		var response requestHTTPResponse
		memoryProcessEventually(t, 3*time.Second, func() bool {
			response = call(method, path, input, headers)
			return response.status != 503
		}, apiLog, workerLog)
		return response
	}
	created := setup("POST", "/api/v1/memories", createInput("Actual routed Memories process"), http.Header{"Idempotency-Key": []string{uuid.NewString()}})
	var record memory.Record
	if json.Unmarshal(created.body, &record) != nil || created.status != 201 || record.OwnerID != owner {
		t.Fatal(created.status, string(created.body), apiLog.String())
	}
	uploaded := setup("POST", "/api/v1/memories/"+record.ID+"/uploads", nativeUploadInput(), http.Header{"Idempotency-Key": []string{uuid.NewString()}})
	var upload uploadwire.Public
	if json.Unmarshal(uploaded.body, &upload) != nil || uploaded.status != 201 || upload.MemoryID != record.ID {
		t.Fatal(uploaded.status, string(uploaded.body), apiLog.String(), workerLog.String())
	}
	current := setup("GET", "/api/v1/memories/"+record.ID, nil, nil)
	if current.status != 200 {
		t.Fatal(current.status, string(current.body), apiLog.String())
	}
	trashed := setup("DELETE", "/api/v1/memories/"+record.ID, nil, http.Header{"Idempotency-Key": []string{uuid.NewString()}, "If-Match": []string{current.headers.Get("ETag")}})
	if trashed.status != 202 {
		t.Fatal(trashed.status, string(trashed.body), apiLog.String())
	}
	var operation struct {
		ID string `json:"operation_id"`
	}
	if json.Unmarshal(trashed.body, &operation) != nil || operation.ID == "" {
		t.Fatal("privacy operation missing", string(trashed.body))
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var journals, actions, published int
	defer func() {
		if !t.Failed() {
			return
		}
		diagnostic, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		var rows []byte
		err := db.QueryRow(diagnostic, `SELECT coalesce(jsonb_agg(jsonb_build_object('kind',kind,'state',state,'attempt',attempt_count,'error',last_error_code,
          'lease_remaining',extract(epoch FROM lease_until-clock_timestamp()),'available_in',extract(epoch FROM available_at-clock_timestamp()))),'[]')
          FROM app.jobs WHERE owner_id=$1 AND (aggregate_id IN($2::uuid,$3::uuid) OR aggregate_id IN(SELECT id FROM app.attachment_actions WHERE owner_id=$1 AND privacy_intent_id=$2))`, owner, operation.ID, upload.ID).Scan(&rows)
		t.Log("Durable job acknowledgement diagnostic", string(rows), err)
		err = db.QueryRow(diagnostic, `SELECT coalesce(jsonb_agg(jsonb_build_object('state',state,'wait_type',wait_event_type,'wait',wait_event,'blocked',cardinality(pg_blocking_pids(pid)),
          'query_kind',CASE WHEN query LIKE '%current_buckets%' THEN 'queue' WHEN query LIKE '%app.jobs%' THEN 'job' ELSE 'other' END)),'[]')
          FROM pg_stat_activity WHERE usename='mp_memories_runtime' AND datname=current_database()`).Scan(&rows)
		t.Log("Healthy primary runtime diagnostic", string(rows), err)
	}()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("New operation effects: journals=%d actions=%d published=%d", journals, actions, published)
		}
	})
	memoryProcessEventually(t, 25*time.Second, func() bool {
		err := db.QueryRow(t.Context(), `SELECT
            (SELECT count(*) FROM app.privacy_intents WHERE owner_id=$1 AND id=$2 AND state='DURABLE'),
            (SELECT count(*) FROM app.attachment_actions WHERE owner_id=$1 AND privacy_intent_id=$2 AND asset_id=$4 AND receipt->>'state'='COMPLETE'),
            (SELECT count(*) FROM runtime.outbox WHERE owner_id=$1 AND dispatched_at IS NOT NULL
                AND convert_from(envelope,'UTF8')::jsonb->'data'->>'entity_id'=$3)`, owner, operation.ID, record.ID, upload.AssetID).Scan(&journals, &actions, &published)
		if err != nil {
			t.Fatal("could not inspect process effects", err)
		}
		return journals == 1 && actions == 1 && published > 0
	}, apiLog, workerLog)
	batch, err := consumer.Fetch(32, jetstream.FetchMaxWait(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	matched := false
	for message := range batch.Messages() {
		var event struct {
			Owner string `json:"owner_id"`
			Data  struct {
				Entity string `json:"entity_id"`
			} `json:"data"`
		}
		if json.Unmarshal(message.Data(), &event) == nil && event.Owner == owner && event.Data.Entity == record.ID {
			matched = true
		}
		if err := message.Ack(); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Error(); err != nil || !matched {
		t.Fatal("new memory event was not delivered by real NATS", err)
	}
	// Fail only the response-ledger acknowledgement. The target transaction
	// commits first; no public retry is allowed until the actual worker has
	// recovered that retained receipt and erased the encrypted command input.
	rejectOwnerAck(t, db, true)
	recoveryKey := uuid.NewString()
	recoveryHash := sha256.Sum256([]byte(recoveryKey))
	recoveryInput := createInput("Recovered by process " + uuid.NewString())
	failed := call("POST", "/api/v1/memories", recoveryInput, http.Header{"Idempotency-Key": []string{recoveryKey}})
	if failed.status != 503 {
		t.Fatal("response-ledger failure not exercised", failed.status, string(failed.body), apiLog.String())
	}
	var commandID, recoveredID, commandState string
	if err := db.QueryRow(t.Context(), `SELECT c.id::text,c.state,m.id::text FROM app.owner_commands c
		JOIN app.memories m ON m.owner_id=c.target_id AND m.title=$3
		WHERE c.actor_id=$1 AND c.route_scope='POST /api/v1/memories' AND c.key_hash=$2`, owner, recoveryHash[:], recoveryInput.Title).
		Scan(&commandID, &commandState, &recoveredID); err != nil || commandState != "ACCEPTED" {
		t.Fatal("accepted command and target effect were not retained", commandState, err)
	}
	rejectOwnerAck(t, db, false)
	var recoveryState string
	var cleared bool
	var leaseRemaining, availableIn, longestLease float64
	defer func() {
		if t.Failed() {
			t.Logf("Retained command recovery: state=%s input_cleared=%t lease_remaining_seconds=%.3f available_in_seconds=%.3f longest_observed_lease_seconds=%.3f", recoveryState, cleared, leaseRemaining, availableIn, longestLease)
		}
	}()
	memoryProcessEventually(t, 10*time.Second, func() bool {
		if err := db.QueryRow(t.Context(), `SELECT state,payload_encrypted IS NULL AND payload_key_id IS NULL,
            coalesce(extract(epoch FROM lease_until-clock_timestamp()),0),extract(epoch FROM available_at-clock_timestamp())
            FROM app.owner_commands WHERE actor_id=$1 AND id=$2`, owner, commandID).Scan(&recoveryState, &cleared, &leaseRemaining, &availableIn); err != nil {
			t.Fatal("could not inspect command recovery", err)
		}
		longestLease = max(longestLease, leaseRemaining)
		return recoveryState == "SUCCEEDED" && cleared
	}, apiLog, workerLog)
	replayed := setup("POST", "/api/v1/memories", recoveryInput, http.Header{"Idempotency-Key": []string{recoveryKey}})
	var recoveryRecord memory.Record
	if replayed.status != 201 || json.Unmarshal(replayed.body, &recoveryRecord) != nil || recoveryRecord.ID != recoveredID {
		t.Fatal("worker recovery changed public command result", replayed.status, string(replayed.body))
	}
	if peers.checks.Load() < 4 {
		t.Fatal("actual API did not revalidate live session on its requests")
	}
	t.Log("Actual Memories API and worker used the shard catalogue: signed delegation/live Identity checks, create/read/upload, re-entrant mTLS proof, owner-qualified action coordinator, encrypted journal ACK, real NATS outbox publication and background recovery of a lost command acknowledgement; all runtime pools limited to one connection per primary")
}

// The two API instances share only durable PostgreSQL state and the keyring.
func verifyRestartAfterLostCommit(t *testing.T, f memoryReadFixture, directory map[string]identity.AccountStatus) {
	t.Helper()
	peers := newMemoryProcessPeers(t, directory)
	keys := memoryProcessKeys(t)
	type creation struct {
		owner, id, key string
		input          memory.Input
	}
	confirmed := []creation{
		{owner: f.actor, key: uuid.NewString(), input: createInput("Already confirmed on shard A")},
		{owner: f.b, key: uuid.NewString(), input: createInput("Already confirmed on shard B")},
	}
	uncertain := creation{
		owner: f.b, key: uuid.NewString(), input: createInput("Saved before the COMMIT reply disappeared"),
	}
	request := func(t *testing.T, client *http.Client, api string, c creation) requestHTTPResponse {
		t.Helper()
		return publicMemoryHTTP(t, client, api, peers.token(t, c.owner), "POST", "/api/v1/memories", c.input,
			http.Header{"Idempotency-Key": []string{c.key}})
	}
	db := f.admins[1]
	var commandID string
	keyHash := sha256.Sum256([]byte(uncertain.key))
	if !t.Run("commit_on_first_process", func(t *testing.T) {
		proxy := testkit.CutCommitACK(t, f.source.Nodes[1].RuntimeDSN, "INSERT INTO app.owner_command_receipts")
		viaProxy := f.source
		viaProxy.Nodes = append([]testkit.SQLShardNode(nil), f.source.Nodes...)
		viaProxy.Nodes[1].RuntimeDSN = proxy.DSN
		api, apiLog, _ := runMemoryAPI(t, viaProxy, peers, keys)
		client := requestHTTPClient(t, "web-bff")
		proxy.Arm()
		if response := request(t, client, api, uncertain); response.status != 503 {
			t.Fatal("API did not report an unknown commit outcome", response.status, apiLog.String())
		}
		select {
		case <-proxy.Dropped:
		default:
			t.Fatal("PostgreSQL did not confirm the selected COMMIT before the connection closed")
		}
		var state string
		err := db.QueryRow(t.Context(), `
			SELECT c.id::text, c.state, m.id::text
			FROM app.owner_commands c
			JOIN app.owner_command_receipts r ON r.id=c.id AND r.target_id=c.target_id
			JOIN app.memories m ON m.owner_id=c.target_id AND m.title=$3
			WHERE c.actor_id=$1 AND c.route_scope='POST /api/v1/memories' AND c.key_hash=$2
		`, uncertain.owner, keyHash[:], uncertain.input.Title).Scan(&commandID, &state, &uncertain.id)
		if err != nil || state != "ACCEPTED" {
			t.Fatal("the target effect or its receipt was lost", state, err)
		}

		for index := range confirmed {
			response := request(t, client, api, confirmed[index])
			var record memory.Record
			if err := json.Unmarshal(response.body, &record); err != nil || response.status != 201 || record.ID == "" {
				t.Fatal("baseline creation failed", response.status, err, apiLog.String())
			}
			confirmed[index].id = record.ID
		}
	}) {
		return
	}

	t.Run("same_key_after_restart", func(t *testing.T) {
		api, apiLog, _ := runMemoryAPI(t, f.source, peers, keys)
		client := requestHTTPClient(t, "web-bff")
		replayed := request(t, client, api, uncertain)
		var replayRecord memory.Record
		if err := json.Unmarshal(replayed.body, &replayRecord); err != nil ||
			replayed.status != 201 || replayRecord.ID != uncertain.id ||
			replayed.headers.Get("Location") != "/api/v1/memories/"+uncertain.id+"?owner_id="+uncertain.owner {
			t.Fatal("replay did not preserve the committed result", replayed.status, err, apiLog.String())
		}
		for _, c := range append(confirmed, uncertain) {
			response := publicMemoryHTTP(t, client, api, peers.token(t, c.owner), "GET",
				"/api/v1/memories/"+c.id+"?owner_id="+c.owner, nil, nil)
			var record memory.Record
			if err := json.Unmarshal(response.body, &record); err != nil ||
				response.status != 200 || record.ID != c.id || record.Body != c.input.Body || record.Title != c.input.Title {
				t.Fatal("a committed memory changed after restart", response.status, err)
			}
		}

		var state string
		var cleared bool
		var records, audit int
		err := db.QueryRow(t.Context(), `
			SELECT c.state, c.payload_encrypted IS NULL,
				(SELECT count(*) FROM app.memories WHERE owner_id=$1 AND title=$3),
				(SELECT count(*) FROM app.audit_events WHERE owner_id=$1 AND entity_id=$4 AND action='memory.created')
			FROM app.owner_commands c
			WHERE c.actor_id=$1 AND c.id=$2
		`, uncertain.owner, commandID, uncertain.input.Title, uncertain.id).Scan(&state, &cleared, &records, &audit)
		if err != nil || state != "SUCCEEDED" || !cleared || records != 1 || audit != 1 {
			t.Fatal("replay duplicated an effect or retained unfinished work", state, cleared, records, audit, err)
		}
		t.Log("Both shards retained confirmed records; the original key returned the committed ID with one creation and one audit event")
	})
}

func TestMemoriesRoutedAPIWorkerProcess(t *testing.T) {
	if os.Getenv("MP_TEST_MEMORIES_BINARY") == "" {
		t.Skip("actual Memories binary fixture required")
	}
	f := memoryReadsFixtureFor(t, "mp_memories_process")
	prepareCommandOwners(t, f)
	directory := commandAuthority(f).statuses
	t.Run("api_and_worker", func(t *testing.T) {
		exerciseMemoryProcesses(t, f.source, directory, f.b)
	})
	t.Run("restart_after_lost_commit", func(t *testing.T) {
		verifyRestartAfterLostCommit(t, f, directory)
	})
}
func TestMemoriesProcessWithUnrelatedPausedPrimary(t *testing.T) {
	if os.Getenv("MP_TEST_MEMORIES_BINARY") == "" {
		t.Skip("actual Memories binary fixture required")
	}
	f := testkit.SQLShards(t, "mp_memories_process")
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	status := identity.AccountStatus{ID: owner, State: "ACTIVE", Generation: 1, Version: 1, AuthVersion: 1, Provisioned: true, Handle: "read_" + owner[:8], DisplayName: "Healthy B", Avatar: "planet-sage"}
	exerciseMemoryProcesses(t, f, map[string]identity.AccountStatus{owner: status}, owner)
}
