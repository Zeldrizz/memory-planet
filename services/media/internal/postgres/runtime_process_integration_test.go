//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	admin "memoryplanet/contracts/administration"
	attachmentwire "memoryplanet/contracts/attachments"
	wire "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/blob"
	"memoryplanet/media/internal/config"
	"memoryplanet/media/internal/postgres"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

// API, transfer and control are actual executable processes. Peers authenticate
// with workload certificates; their controlled answers do not prove the full
// Identity/Memories/Archives journey or the codec sandbox, which are separate.
type mediaProcessLog struct {
	mu   sync.Mutex
	data []byte
}

func (l *mediaProcessLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.data = append(l.data, p...)
	if len(l.data) > 64<<10 {
		l.data = l.data[len(l.data)-(64<<10):]
	}
	return len(p), nil
}
func (l *mediaProcessLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.data)
}

func mediaProcessCommand(t *testing.T, env map[string]string, args ...string) *exec.Cmd {
	t.Helper()
	binary := os.Getenv("MP_TEST_MEDIA_BINARY")
	if binary == "" {
		t.Skip("actual Media executable fixture required")
	}
	command := exec.Command(binary, args...)
	if len(args) == 1 && args[0] == "codec-worker" {
		if launcher := os.Getenv("MP_TEST_MEDIA_CODEC_LAUNCHER"); launcher != "" {
			command = exec.Command(launcher, "--info-fd", "3", "--", binary, args[0])
		}
	}
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "MP_") {
			command.Env = append(command.Env, v)
		}
	}
	for k, v := range env {
		command.Env = append(command.Env, k+"="+v)
	}
	return command
}
func mediaProcessCLI(t *testing.T, env map[string]string, args ...string) {
	t.Helper()
	command := mediaProcessCommand(t, env, args...)
	var log mediaProcessLog
	command.Stdout = &log
	command.Stderr = &log
	if err := command.Run(); err != nil {
		t.Fatal("Media CLI failed", args[0], err, log.String())
	}
}
func startMediaProcess(t *testing.T, env map[string]string, args ...string) *mediaProcessLog {
	t.Helper()
	command := mediaProcessCommand(t, env, args...)
	log := &mediaProcessLog{}
	var identifyCodec func() *os.Process
	if len(args) == 1 && args[0] == "codec-worker" && os.Getenv("MP_TEST_MEDIA_CODEC_LAUNCHER") != "" {
		identifyCodec = codecProcessIdentity(t, command)
	}
	command.Stdout = log
	command.Stderr = log
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	stopProcess := command.Process
	t.Cleanup(func() {
		if stopProcess != command.Process {
			defer stopProcess.Release()
		}
		select {
		case err := <-done:
			t.Error("Media exited before shutdown", err, log.String())
			return
		default:
		}
		_ = stopProcess.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Error("Media shutdown failed", err, log.String())
			}
		case <-time.After(12 * time.Second):
			_ = command.Process.Kill()
			t.Error("Media failed to stop", log.String())
		}
	})
	if identifyCodec != nil {
		stopProcess = identifyCodec()
	}
	return log
}
func mediaProcessEventually(t *testing.T, check func() bool, logs ...*mediaProcessLog) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if check() {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			for _, log := range logs {
				t.Log(log.String())
			}
			t.Fatal("Media process did not reach expected durable state")
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
}
func mediaProcessAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}
func mediaProcessTLS(role string) identitytls.Files {
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", role)
	return identitytls.Files{Certificate: filepath.Join(directory, "cert.pem"), Key: filepath.Join(directory, "key.pem"), CA: filepath.Join(directory, "ca.pem")}
}
func mediaProcessPeer(t *testing.T, role string, handler http.Handler) string {
	t.Helper()
	tlsConfig, err := identitytls.Server(mediaProcessTLS(role))
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewUnstartedServer(identitytls.Permit(handler, "media"))
	api.TLS = tlsConfig
	api.StartTLS()
	t.Cleanup(api.Close)
	return api.URL
}
func mediaProcessHTTP(t *testing.T, role string) *http.Client {
	t.Helper()
	tlsConfig, err := identitytls.Client(mediaProcessTLS(role), "media")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(tlsConfig)
	t.Cleanup(client.CloseIdleConnections)
	return client
}
func mediaProcessRequest(t *testing.T, client *http.Client, method, url string, input, output any) int {
	t.Helper()
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := client.Do(req)
	if err != nil {
		t.Fatal("Media HTTP request failed", err)
	}
	defer response.Body.Close()
	if output != nil && response.StatusCode < 300 {
		if err := json.NewDecoder(response.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	return response.StatusCode
}

func TestMediaRuntimeProcesses(t *testing.T) {
	exerciseMediaRuntimeProcesses(t, "mp_media_process", "")
}

func TestMediaImageCodecRuntimeProcess(t *testing.T) {
	requireCodecRuntime(t)
	exerciseMediaRuntimeProcesses(t, "mp_media_codec_image", "IMAGE")
}

func TestMediaVideoCodecRuntimeProcess(t *testing.T) {
	requireCodecRuntime(t)
	exerciseMediaRuntimeProcesses(t, "mp_media_codec_video", "VIDEO")
}

func requireCodecRuntime(t *testing.T) {
	t.Helper()
	if os.Getenv("MP_TEST_MEDIA_CODEC_LAUNCHER") == "" {
		t.Skip("isolated native codec launcher with real image dependencies required")
	}
}

func exerciseMediaRuntimeProcesses(t *testing.T, database, codecKind string) {
	t.Helper()
	ctx := t.Context()
	sql := testkit.SQLShards(t, database)
	catalog, directory := mediaCatalog(t, sql)
	runtimePath := filepath.Join(directory, "catalog.json")
	var spec shards.Spec
	raw, err := os.ReadFile(runtimePath)
	if err != nil || json.Unmarshal(raw, &spec) != nil {
		t.Fatal("runtime catalogue unavailable", err)
	}
	for i, node := range sql.Nodes {
		spec.Shards[i].DSNFile = "migration-" + node.ID + ".dsn"
		if err := os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(node.MigrationDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	migrationPath := filepath.Join(directory, "migration.json")
	raw, _ = json.Marshal(spec)
	if err := os.WriteFile(migrationPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	commandEnv := map[string]string{"MP_RECOVERY_EPOCH": sql.Epoch, "MP_SHARD_CATALOG_FILE": runtimePath, "MP_MIGRATION_SHARD_CATALOG_FILE": migrationPath}
	admins := []*pgx.Conn{}
	for _, node := range sql.Nodes {
		one := map[string]string{}
		for k, v := range commandEnv {
			one[k] = v
		}
		one["MP_DATABASE_URL"] = node.MigrationDSN
		mediaProcessCLI(t, one, "migrate")
		mediaProcessCLI(t, one, "initialize-shard", node.ID)
		db, err := pgx.Connect(ctx, node.AdminDSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close(context.Background()) })
		admins = append(admins, db)
	}
	payload := mediaRuntimePayload(t, codecKind)
	in := preparation(&postgres.Store{Epoch: sql.Epoch}, mediaStatus(quotaOwnerB), int64(len(payload)))
	if codecKind != "" {
		in.Kind = codecKind
		in.Input.Filename, in.Input.MIME = "fixture.png", "image/png"
		if codecKind == "VIDEO" {
			in.Input.Filename, in.Input.MIME = "fixture.mp4", "video/mp4"
		}
	}
	admission := overrideCommand(quotaOwnerB, quotaOwnerA, 1, 2<<30, false)
	var receipts atomic.Int64
	identityURL := mediaProcessPeer(t, "identity", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/internal/v1/accounts/"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/v1/accounts/"), "/status")
			if id != quotaOwnerA && id != quotaOwnerB {
				w.WriteHeader(404)
				return
			}
			_ = servicehttp.JSON(w, 200, mediaStatus(id))
		case r.Method == "GET" && r.URL.Path == "/internal/v1/admin/commands/"+admission.ID && r.URL.Query().Get("actor") == quotaOwnerB:
			_ = servicehttp.JSON(w, 200, admission)
		case r.Method == "PUT" && r.URL.Path == "/internal/v1/admin/commands/"+admission.ID+"/receipt" && r.URL.Query().Get("actor") == quotaOwnerB:
			var receipt admin.Receipt
			if json.NewDecoder(r.Body).Decode(&receipt) != nil || !receipt.Valid() || receipt.CommandID != admission.ID || receipt.ErrorCode != "" {
				w.WriteHeader(422)
				return
			}
			receipts.Add(1)
			w.WriteHeader(204)
		default:
			w.WriteHeader(404)
		}
	}))
	var readyResults atomic.Int64
	memoryURL := mediaProcessPeer(t, "memories", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if codecKind != "" && r.Method == "POST" && r.URL.Path == "/internal/v1/attachments/"+in.Fence.AssetID+":activate" {
			var result attachmentwire.Result
			if json.NewDecoder(r.Body).Decode(&result) != nil || result.Fence != in.Fence || result.Revision < 1 {
				w.WriteHeader(422)
				return
			}
			if result.State == "READY" {
				readyResults.Add(1)
			}
			_ = servicehttp.JSON(w, 200, attachmentwire.Receipt{Fence: result.Fence, State: result.State, Version: 1, Revision: result.Revision})
			return
		}
		if r.Method == "GET" && r.URL.Path == "/internal/v1/upload-sagas/"+in.Fence.UploadID && r.URL.Query().Get("owner_id") == quotaOwnerB {
			_ = servicehttp.JSON(w, 200, in)
			return
		}
		w.WriteHeader(404)
	}))
	reject := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	archivesURL := mediaProcessPeer(t, "archives", reject)
	journalURL := mediaProcessPeer(t, "privacy-journal", reject)
	env := mediaProcessEnvironment(t, sql.Epoch, runtimePath, mediaPeerEndpoints{identity: identityURL, memories: memoryURL, archives: archivesURL, journal: journalURL})
	address := env["MP_LISTEN"]
	apiLog := startMediaProcess(t, env)
	identityHTTP, memoriesHTTP := mediaProcessHTTP(t, "identity"), mediaProcessHTTP(t, "memories")
	origin := "https://" + address
	mediaProcessEventually(t, func() bool {
		req, _ := http.NewRequestWithContext(ctx, "GET", origin+"/health/live", nil)
		res, err := identityHTTP.Do(req)
		if err != nil {
			return false
		}
		res.Body.Close()
		return res.StatusCode == 204
	}, apiLog)
	command := provisionMediaFixture(mediaStatus(quotaOwnerB), sql.Epoch)
	provisionURL := origin + "/internal/v1/accounts/" + quotaOwnerB + "/provision"
	if status := mediaProcessRequest(t, identityHTTP, "PUT", provisionURL, command, nil); status != 503 {
		t.Fatal("actual API admitted an uninitialized primary", status)
	}
	for _, args := range [][]string{{"initialize-archive-capacity", "268435456"}, {"initialize-quota-policy"}, {"initialize-quota-coordinator"}, {"initialize-runtime"}, {"initialize-runtime"}} {
		mediaProcessCLI(t, commandEnv, args...)
	}
	for _, owner := range []string{quotaOwnerA, quotaOwnerB} {
		command := provisionMediaFixture(mediaStatus(owner), sql.Epoch)
		if status := mediaProcessRequest(t, identityHTTP, "PUT", origin+"/internal/v1/accounts/"+owner+"/provision", command, nil); status != 204 {
			t.Fatal("actual provision failed", status)
		}
	}
	ref := admin.CommandReference{ActorID: admission.Command.ActorID, ID: admission.ID, BindingHash: admission.BindingHash}
	var submitted admin.QuotaSubmission
	if codecKind == "" {
		if status := mediaProcessRequest(t, identityHTTP, "POST", origin+"/internal/v1/admin/quota-commands", ref, &submitted); status != 202 || submitted.State != "ACCEPTED" {
			t.Fatal("new command did not transfer durable responsibility", status, submitted.State)
		}
	}
	// The sender makes no more command calls. The actual control process must
	// finish the queue, store the author-home receipt and deliver it to Identity.
	controlEnv := map[string]string{}
	for k, v := range env {
		controlEnv[k] = v
	}
	controlEnv["MP_DIAGNOSTICS_ADDR"] = mediaProcessAddress(t)
	controlLog := startMediaProcess(t, controlEnv, "control-worker")
	t.Cleanup(func() {
		if os.Getenv("MP_TEST_QUOTA_DIAGNOSTICS") != "true" {
			return
		}
		for _, line := range strings.Split(controlLog.String(), "\n") {
			if strings.Contains(line, `"message":"media quota step failed"`) {
				t.Log("quota step diagnostic", line)
			}
		}
	})
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for i, db := range admins {
			var raw []byte
			err := db.QueryRow(context.Background(), `SELECT coalesce(jsonb_agg(jsonb_build_object('state',state,'wait_type',wait_event_type,'wait',wait_event,'blocked',cardinality(pg_blocking_pids(pid)),'query_kind',CASE
                WHEN query LIKE '%quota%' THEN 'quota'
                WHEN query LIKE '%current_buckets%' THEN 'queue'
                WHEN query LIKE '%runtime_control%' THEN 'runtime'
                ELSE 'other' END)),'[]') FROM pg_stat_activity WHERE usename='mp_media_runtime' AND datname=current_database()`).Scan(&raw)
			t.Log("runtime process SQL diagnostic", i, string(raw), err)
		}
		var raw []byte
		err := admins[0].QueryRow(context.Background(), `SELECT jsonb_build_object('workflows',(SELECT jsonb_agg(jsonb_build_object('state',state,'next',next_target)) FROM app.quota_workflows),'coordinator',(SELECT jsonb_build_object('active',active_id IS NOT NULL,'lease_live',lease_until>clock_timestamp()) FROM app.quota_coordinator_state WHERE singleton))`).Scan(&raw)
		t.Log("quota durable diagnostic", string(raw), err)
		response, err := http.Get("http://" + controlEnv["MP_DIAGNOSTICS_ADDR"] + "/metrics")
		if err == nil {
			defer response.Body.Close()
			data, _ := io.ReadAll(io.LimitReader(response.Body, 4<<20))
			for _, line := range strings.Split(string(data), "\n") {
				if strings.HasPrefix(line, "memoryplanet_shard_transactions_total") {
					t.Log("router transaction diagnostic", line)
				}
			}
		}

	})
	// Administrative handoff is a separate scenario. Codec cases leave this
	// queue empty and exercise the real control process only for result delivery.
	if codecKind == "" {
		mediaProcessEventually(t, func() bool { return receipts.Load() > 0 }, apiLog, controlLog)
		var limit int64
		if err := admins[0].QueryRow(ctx, `SELECT limit_bytes FROM app.storage_accounts WHERE owner_id=$1`, quotaOwnerA).Scan(&limit); err != nil || limit != 2<<30 {
			t.Fatal("control worker failed target quota effect", limit, err)
		}
		mediaProcessEventually(t, func() bool {
			var n int
			err := admins[1].QueryRow(ctx, `SELECT count(*) FROM runtime.outbox WHERE owner_id=$1 AND dispatched_at IS NOT NULL AND convert_from(envelope,'UTF8')::jsonb->>'aggregate_id'=$2`, quotaOwnerB, admission.ID).Scan(&n)
			return err == nil && n == 1
		}, controlLog)
	}
	var prepared wire.Prepared
	if status := mediaProcessRequest(t, memoriesHTTP, "PUT", origin+"/internal/v1/uploads/"+in.Fence.UploadID, in, &prepared); status != 200 || prepared.Fence != in.Fence {
		t.Fatal("actual upload preparation failed", status)
	}
	transferEnv := map[string]string{}
	for k, v := range env {
		transferEnv[k] = v
	}
	transferEnv["MP_DIAGNOSTICS_ADDR"] = mediaProcessAddress(t)
	transferLog := startMediaProcess(t, transferEnv, "transfer-worker")
	_, router := mediaRouter(t, sql)
	repository, err := postgres.NewRoutedRepository(router)
	if err != nil {
		t.Fatal(err)
	}
	var transfer processing.Upload
	mediaProcessEventually(t, func() bool {
		var err error
		transfer, err = repository.Upload(ctx, quotaOwnerB, in.Fence.UploadID)
		return err == nil && transfer.State == "UPLOADING"
	}, transferLog)
	sum := sha256.Sum256(payload)
	part := blob.Part{Number: 1, Bytes: int64(len(payload)), SHA256: hex.EncodeToString(sum[:])}
	access := wire.Access{Fence: in.Fence, Mutable: true}
	if _, err := repository.DeclareParts(ctx, mediaStatus(quotaOwnerB), access, []blob.Part{part}); err != nil {
		t.Fatal(err)
	}
	objectsClient := inventoryObjectStore(t)
	signed, err := objectsClient.PresignPart(ctx, transfer.Key, transfer.StorageID, part, transfer.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	put, err := http.NewRequestWithContext(ctx, "PUT", signed.URL, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range signed.Headers {
		put.Header.Set(k, v)
	}
	response, err := http.DefaultClient.Do(put)
	if err != nil {
		t.Fatal("signed multipart upload failed")
	}
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatal("S3 rejected signed multipart", response.StatusCode)
	}
	part.ETag = response.Header.Get("ETag")
	complete := processing.Completion{IdempotencyKey: uuid.NewString(), SHA256: part.SHA256, Parts: []blob.Part{part}}
	if _, err := repository.CompleteUpload(ctx, mediaStatus(quotaOwnerB), access, complete); err != nil {
		t.Fatal(err)
	}
	mediaProcessEventually(t, func() bool {
		out, err := repository.Upload(ctx, quotaOwnerB, in.Fence.UploadID)
		return err == nil && out.State == "STORED"
	}, transferLog, controlLog)
	body, info, err := objectsClient.Read(ctx, transfer.Key, "")
	if err != nil {
		t.Fatal(err)
	}
	actual, readErr := io.ReadAll(io.LimitReader(body, int64(len(payload))+1))
	body.Close()
	if readErr != nil || info.Bytes != int64(len(payload)) || !bytes.Equal(payload, actual) {
		t.Fatal("physical uploaded bytes differ", readErr)
	}
	if codecKind != "" {
		codecEnv := make(map[string]string, len(env)+1)
		for k, v := range env {
			codecEnv[k] = v
		}
		codecEnv["MP_DIAGNOSTICS_ADDR"] = mediaProcessAddress(t)
		codecEnv["MP_SCRATCH_DIR"] = t.TempDir()
		codecLog := startMediaProcess(t, codecEnv, "codec-worker")
		verifyMediaCodecOutcome(t, repository, objectsClient, admins[1], in.Fence, codecKind, len(payload), &readyResults, codecLog, controlLog)
	}
	var misplaced int
	if err := admins[0].QueryRow(ctx, `SELECT count(*) FROM app.physical_assets WHERE owner_id=$1`, quotaOwnerB).Scan(&misplaced); err != nil || misplaced != 0 {
		t.Fatal("API or workers wrote the other owner primary", misplaced, err)
	}
	if catalog.Service() != "media" {
		t.Fatal("unexpected process catalogue")
	}
}

type mediaPeerEndpoints struct{ identity, memories, archives, journal string }

func mediaProcessEnvironment(t *testing.T, epoch, runtimePath string, peers mediaPeerEndpoints) map[string]string {
	t.Helper()
	keys := config.Keys{Journal: securetoken.Keyring{Current: "process", Keys: map[string][]byte{"process": bytes.Repeat([]byte{7}, 32)}}}
	keyPath := filepath.Join(t.TempDir(), "keys.json")
	raw, _ := json.Marshal(keys)
	if err := os.WriteFile(keyPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	var objects struct {
		Endpoint, Region, Bucket string
		Access                   string `json:"access_key"`
		Secret                   string `json:"secret_key"`
	}
	raw, err := os.ReadFile(os.Getenv("MP_TEST_OBJECT_STORE"))
	if err != nil || json.Unmarshal(raw, &objects) != nil {
		t.Fatal("object-store fixture required", err)
	}
	files := mediaProcessTLS("media")
	address := mediaProcessAddress(t)
	env := map[string]string{
		"MP_RECOVERY_EPOCH": epoch, "MP_SHARD_CATALOG_FILE": runtimePath, "MP_DATABASE_MAX_CONNS_PER_SHARD": "1",
		"MP_LISTEN": address, "MP_DIAGNOSTICS_ADDR": mediaProcessAddress(t), "MP_KEYS_FILE": keyPath,
		"MP_TLS_CERT_FILE": files.Certificate, "MP_TLS_KEY_FILE": files.Key, "MP_TLS_CA_FILE": files.CA,
		"MP_IDENTITY_URL": peers.identity, "MP_MEMORIES_URL": peers.memories, "MP_ARCHIVES_URL": peers.archives, "MP_JOURNAL_URL": peers.journal,
		"MP_NATS_URL": os.Getenv("MP_TEST_NATS_URL"), "MP_S3_REGION": objects.Region, "MP_S3_BUCKET": objects.Bucket,
		"MP_S3_ENDPOINT": objects.Endpoint, "MP_S3_PUBLIC_ENDPOINT": objects.Endpoint, "MP_S3_ACCESS_KEY": objects.Access, "MP_S3_SECRET_KEY": objects.Secret,
	}
	return env
}

func TestMediaAPIWithUnavailableControl(t *testing.T) {
	ctx := t.Context()
	sql := testkit.SQLShards(t, "mp_media_process")
	catalog, directory := mediaCatalog(t, sql)
	freshOwner := mediaOwner(t, catalog, "shard-b")
	identity := mediaProcessPeer(t, "identity", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/v1/accounts/"), "/status")
		if r.Method == "GET" && (id == freshOwner || id == quotaOwnerA || id == quotaOwnerB) {
			_ = servicehttp.JSON(w, 200, mediaStatus(id))
			return
		}
		w.WriteHeader(404)
	}))
	reject := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	peers := mediaPeerEndpoints{identity: identity, memories: mediaProcessPeer(t, "memories", reject), archives: mediaProcessPeer(t, "archives", reject), journal: mediaProcessPeer(t, "privacy-journal", reject)}
	env := mediaProcessEnvironment(t, sql.Epoch, filepath.Join(directory, "catalog.json"), peers)
	log := startMediaProcess(t, env)
	client := mediaProcessHTTP(t, "identity")
	origin := "https://" + env["MP_LISTEN"]
	mediaProcessEventually(t, func() bool {
		req, _ := http.NewRequestWithContext(ctx, "GET", origin+"/health/live", nil)
		res, err := client.Do(req)
		if err != nil {
			return false
		}
		res.Body.Close()
		return res.StatusCode == 204
	}, log)
	in := provisionMediaFixture(mediaStatus(freshOwner), sql.Epoch)
	if status := mediaProcessRequest(t, client, "PUT", origin+"/internal/v1/accounts/"+freshOwner+"/provision", in, nil); status != 204 {
		t.Fatal("healthy owner API depended on paused control primary", status)
	}
	db, err := pgx.Connect(ctx, sql.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	var id string
	if err := db.QueryRow(ctx, `SELECT id::text FROM app.upload_sessions WHERE owner_id=$1 AND state='STORED'`, quotaOwnerB).Scan(&id); err != nil {
		t.Fatal(err)
	}
	var out wire.Public
	if status := mediaProcessRequest(t, mediaProcessHTTP(t, "memories"), "POST", origin+"/internal/v1/prepared-uploads/"+id, map[string]string{"owner_id": quotaOwnerB}, &out); status != 200 || out.ID != id || out.State != "STORED" {
		t.Fatal("healthy upload read depended on control primary", status, out.State)
	}
	if status := mediaProcessRequest(t, client, "PUT", origin+"/internal/v1/accounts/"+quotaOwnerA+"/provision", provisionMediaFixture(mediaStatus(quotaOwnerA), sql.Epoch), nil); status != 503 {
		t.Fatal("unavailable owner silently used a different primary", status)
	}
}
