//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	wire "memoryplanet/contracts/discovery"
	"memoryplanet/discovery/internal/postgres"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/shards"
)

func unusedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func discoveryClient(t *testing.T, workload string) *http.Client {
	t.Helper()
	folder := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", workload)
	configuration, err := identitytls.Client(identitytls.Files{Certificate: filepath.Join(folder, "cert.pem"), Key: filepath.Join(folder, "key.pem"), CA: filepath.Join(folder, "ca.pem")}, "discovery")
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: configuration}, Timeout: 2 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func apiRequest(t *testing.T, client *http.Client, method, endpoint string, body any) (int, []byte) {
	t.Helper()
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	request, err := http.NewRequest(method, endpoint, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal("Discovery HTTP request failed", err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, raw
}

func cacheMetric(t *testing.T, diagnostics, name, outcome string) float64 {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	status, body := apiRequest(t, client, "GET", "http://"+diagnostics+"/metrics", nil)
	if status != 200 {
		t.Fatal("metrics endpoint unavailable", status)
	}
	prefix := name + `{outcome="` + outcome + `"} `
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(line, prefix) {
			value, err := strconv.ParseFloat(strings.TrimPrefix(line, prefix), 64)
			if err != nil {
				t.Fatal(err)
			}
			return value
		}
	}
	t.Fatal("expected cache metric absent", name, outcome)
	return 0
}

func startDiscoveryAPI(t *testing.T, catalogPath, sha string) (string, string, func()) {
	t.Helper()
	binary := os.Getenv("MP_TEST_DISCOVERY_BINARY")
	if binary == "" {
		t.Fatal("compiled Discovery binary required")
	}
	address, diagnostics := unusedAddress(t), unusedAddress(t)
	environment := map[string]string{}
	for _, entry := range os.Environ() {
		key, value, _ := strings.Cut(entry, "=")
		environment[key] = value
	}
	delete(environment, "MP_DATABASE_URL")
	folder := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", "discovery")
	redis, err := url.Parse(os.Getenv("MP_TEST_REDIS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{
		"GOMAXPROCS": "2", "MP_LISTEN": address, "MP_DIAGNOSTICS_ADDR": diagnostics,
		"MP_SHARD_CATALOG_FILE": catalogPath, "MP_GEONAMES_SHA256": sha,
		"MP_DATABASE_MAX_CONNS_PER_SHARD": "1",
		"MP_IDENTITY_URL":                 "https://identity.invalid:8443", "MP_MEMORIES_URL": "https://memories.invalid:8443",
		"MP_TLS_CERT_FILE": filepath.Join(folder, "cert.pem"), "MP_TLS_KEY_FILE": filepath.Join(folder, "key.pem"), "MP_TLS_CA_FILE": filepath.Join(folder, "ca.pem"),
		"MP_REDIS_MODE": "single", "MP_REDIS_ADDRESSES": redis.Host,
		"MP_REDIS_PASSWORD_FILE": os.Getenv("MP_TEST_REDIS_PASSWORD_FILE"), "MP_REDIS_CACHE_KEY_FILE": os.Getenv("MP_TEST_REDIS_CACHE_KEY_FILE"),
	} {
		environment[key] = value
	}
	log, err := os.CreateTemp(t.TempDir(), "discovery-api-*.log")
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(binary)
	for key, value := range environment {
		command.Env = append(command.Env, key+"="+value)
	}
	command.Stdout, command.Stderr = log, log
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait(); close(done) }()
	stop := sync.OnceFunc(func() {
		_ = command.Process.Signal(os.Interrupt)
		select {
		case err := <-done:
			if err != nil {
				t.Error("Discovery process shutdown failed", err)
			}
		case <-time.After(30 * time.Second):
			_ = command.Process.Kill()
			<-done
			t.Error("Discovery process did not stop gracefully")
		}
		_ = log.Close()
	})
	t.Cleanup(stop)
	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			raw, _ := os.ReadFile(log.Name())
			t.Fatal("Discovery exited before readiness", err, string(raw))
		default:
		}
		response, err := client.Get("http://" + diagnostics + "/health/ready")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == 204 {
				return address, diagnostics, stop
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	raw, _ := os.ReadFile(log.Name())
	t.Fatal("Discovery did not become ready", string(raw))
	return "", "", stop
}

func TestRoutedDiscoveryAPI(t *testing.T) {
	fixture, router, stores, admins := routedProjectionFixture(t, "mp_discovery_api")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	row := "1512569\tTashkent\tTashkent\tТашкент,Тошкент\t41.26465\t69.21627\tP\tPPLC\tUZ\t\t\t\t\t\t2100000\t\t0\tAsia/Tashkent\t2026-09-01\n"
	path, sha := cityZIP(t, row)
	for _, node := range fixture.Nodes {
		migration, err := pgx.Connect(ctx, node.MigrationDSN)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := migration.Exec(ctx, `SET ROLE mp_discovery_owner`); err != nil {
			t.Fatal(err)
		}
		_, err = (&postgres.Store{Pool: migration, Epoch: fixture.Epoch}).ImportCities(ctx, path, sha, 1)
		_ = migration.Close(ctx)
		if err != nil {
			t.Fatal(err)
		}
	}
	repository, err := postgres.NewRoutedRepository(router, sha)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	owners := []string{"00000000-0000-0000-0000-000000000001", "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"}
	points := []wire.Point{{ID: uuid.NewString(), Longitude: 69.25, Latitude: 41.31}, {ID: uuid.NewString(), Longitude: 69.28, Latitude: 41.32}}
	for index, owner := range owners {
		schedule(t, stores[index], owner, 1, 4)
		build, err := stores[index].ClaimBuild(ctx)
		if err != nil {
			t.Fatal(err)
		}
		query := candidateQuery(stores[index], owner, 4)
		if err := stores[index].ApplyPage(ctx, build, wire.SnapshotPage{Revision: query.Revision, Items: []wire.Point{points[index]}}); err != nil {
			t.Fatal(err)
		}
	}
	directory := t.TempDir()
	spec := shards.Spec{Format: 1, MapVersion: 1, Service: "discovery", RecoveryEpoch: fixture.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	for index, name := range []string{"a.dsn", "b.dsn"} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(fixture.Nodes[index].RuntimeDSN), 0600); err != nil {
			t.Fatal(err)
		}
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	catalogPath := filepath.Join(directory, "catalog.json")
	if err := os.WriteFile(catalogPath, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MP_RECOVERY_EPOCH", fixture.Epoch)
	address, diagnostics, stop := startDiscoveryAPI(t, catalogPath, sha)
	memories, bff := discoveryClient(t, "memories"), discoveryClient(t, "web-bff")
	query := candidateQuery(stores[0], owners[0], 4)
	for range 2 {
		status, body := apiRequest(t, memories, "POST", "https://"+address+"/internal/v1/candidates", query)
		var out wire.Candidates
		if status != 200 || json.Unmarshal(body, &out) != nil || !out.Complete || len(out.IDs) != 1 || out.IDs[0] != points[0].ID {
			t.Fatal("running API selected wrong owner data", status, string(body))
		}
	}
	if cacheMetric(t, diagnostics, "memoryplanet_discovery_candidate_loads_total", "success") != 1 || cacheMetric(t, diagnostics, "memoryplanet_discovery_cache_reads_total", "hit") < 1 {
		t.Fatal("real Redis was not used for a warm API read")
	}
	if status, _ := apiRequest(t, bff, "POST", "https://"+address+"/internal/v1/candidates", query); status != 403 {
		t.Fatal("BFF bypassed private candidate caller restriction", status)
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	if status, _ := apiRequest(t, memories, "POST", "https://"+address+"/internal/v1/candidates", query); status != 503 {
		t.Fatal("warm Redis bypassed a bucket fence", status)
	}
	if cacheMetric(t, diagnostics, "memoryplanet_discovery_candidate_loads_total", "success") != 1 {
		t.Fatal("fenced read unexpectedly reloaded source")
	}
	memories.CloseIdleConnections()
	bff.CloseIdleConnections()
	stop()
	address, diagnostics, _ = startDiscoveryAPI(t, catalogPath, sha)
	t.Cleanup(func() { memories.CloseIdleConnections(); bff.CloseIdleConnections() })
	if status, _ := apiRequest(t, memories, "POST", "https://"+address+"/internal/v1/candidates", query); status != 503 {
		t.Fatal("new process accepted persistent cache for a fenced bucket", status)
	}
	if cacheMetric(t, diagnostics, "memoryplanet_discovery_cache_reads_total", "hit") < 1 || cacheMetric(t, diagnostics, "memoryplanet_discovery_candidate_loads_total", "success") != 0 {
		t.Fatal("restart did not exercise the retained Redis cache")
	}
	if status, body := apiRequest(t, bff, "GET", "https://"+address+"/internal/v1/public/api/v1/map/cities?q="+url.QueryEscape("Ташкент"), nil); status != 200 || !bytes.Contains(body, []byte("geonames:1512569")) {
		t.Fatal("replicated public catalogue unavailable", status, string(body))
	}
	if _, err := admins[0].Exec(ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=1987`); err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	statuses := make(chan int, 12)
	for range 12 {
		group.Go(func() {
			data, _ := json.Marshal(query)
			request, _ := http.NewRequest("POST", "https://"+address+"/internal/v1/candidates", bytes.NewReader(data))
			request.Header.Set("Content-Type", "application/json")
			response, err := memories.Do(request)
			if err != nil {
				statuses <- 0
				return
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			statuses <- response.StatusCode
		})
	}
	group.Wait()
	close(statuses)
	success := 0
	for status := range statuses {
		if status == 200 {
			success++
		} else if status != 503 {
			t.Fatal("cache/guard requests did not finish within one-connection admission bounds", status)
		}
	}
	if success == 0 {
		t.Fatal("all coalesced requests failed with a one-connection pool")
	}
	if _, err := admins[0].Exec(ctx, `UPDATE app.owner_segments SET desired_revision=5 WHERE owner_id=$1`, owners[0]); err != nil {
		t.Fatal(err)
	}
	status, body := apiRequest(t, memories, "POST", "https://"+address+"/internal/v1/candidates", query)
	var stale wire.Candidates
	if status != 200 || json.Unmarshal(body, &stale) != nil || stale.Complete || len(stale.IDs) != 0 {
		t.Fatal("cached older projection remained complete", status, string(body))
	}
	operator, err := pgx.Connect(ctx, fixture.Nodes[0].MigrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer operator.Close(context.Background())
	freeze := recovery.Fence{SetID: uuid.NewString(), Epoch: 1}
	if _, err := recovery.Change(ctx, operator, freeze, true); err != nil {
		t.Fatal(err)
	}
	if status, _ := apiRequest(t, memories, "POST", "https://"+address+"/internal/v1/candidates", query); status != 503 {
		t.Fatal("cache bypassed recovery freeze", status)
	}
	other := candidateQuery(stores[1], owners[1], 4)
	if status, body := apiRequest(t, memories, "POST", "https://"+address+"/internal/v1/candidates", other); status != 200 {
		t.Fatal("healthy owner blocked by unrelated frozen shard", status, string(body))
	}
	if status, body := apiRequest(t, bff, "GET", "https://"+address+"/internal/v1/public/api/v1/map/cities?q=Tashkent", nil); status != 200 {
		t.Fatal("public reference-data failover failed", status, string(body))
	}
	if _, err := recovery.Change(ctx, operator, freeze, false); err != nil {
		t.Fatal(err)
	}
	t.Log(fmt.Sprintf("Running Discovery API used both TLS primaries and real Redis; warm-cache fencing survived process restart, and %d/12 concurrent requests succeeded without nested-pool deadlock", success))
}
