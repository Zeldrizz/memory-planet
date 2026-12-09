//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"mime/quotedprintable"
	"net"
	"net/http"
	email "net/mail"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	adminwire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/config"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/identitytls"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func processAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	return address
}
func processEnvironment(values map[string]string) []string {
	out := []string{}
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "MP_") {
			out = append(out, value)
		}
	}
	for name, value := range values {
		out = append(out, name+"="+value)
	}
	return out
}
func processCatalogue(t *testing.T, fixture testkit.SQLShardFixture, migration bool) string {
	t.Helper()
	directory := t.TempDir()
	spec := shards.Spec{Format: 1, MapVersion: 1, Service: "identity", RecoveryEpoch: fixture.Epoch,
		Shards:     []shards.Endpoint{{ID: "shard-a", DSNFile: "a.dsn"}, {ID: "shard-b", DSNFile: "b.dsn"}},
		Placements: []shards.Placement{{First: 0, Last: 2047, ShardID: "shard-a", Generation: 1}, {First: 2048, Last: 4095, ShardID: "shard-b", Generation: 1}}}
	for i, node := range fixture.Nodes {
		dsn := node.RuntimeDSN
		if migration {
			dsn = node.MigrationDSN
		}
		if err := os.WriteFile(filepath.Join(directory, spec.Shards[i].DSNFile), []byte(dsn), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "catalog.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
func processKeys(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	keyring := func(value byte) security.Keyring {
		return security.Keyring{Current: "process", Keys: map[string][]byte{"process": bytes.Repeat([]byte{value}, 32)}}
	}
	raw, err := json.Marshal(config.Keys{CSRF: keyring(1), Mail: keyring(2), Journal: keyring(3)})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "keys.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
func processSigner(t *testing.T) string {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "signer.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
func identityProcess(t *testing.T, env map[string]string, args ...string) (*workerLogBuffer, <-chan error) {
	t.Helper()
	binary := os.Getenv("MP_TEST_IDENTITY_BINARY")
	if binary == "" {
		t.Skip("isolated fixture must build the actual Identity binary")
	}
	command := exec.Command(binary, args...)
	command.Env = processEnvironment(env)
	log := &workerLogBuffer{}
	command.Stdout = log
	command.Stderr = log
	if err := command.Start(); err != nil {
		t.Fatal("could not start actual identity process", err)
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
			var exitError *exec.ExitError
			terminated := errors.As(err, &exitError) && exitError.ProcessState.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM
			if err != nil && !terminated {
				t.Error("identity process exited", err, log.Snapshot())
			}
		case <-time.After(12 * time.Second):
			_ = command.Process.Kill()
			t.Error("identity process did not stop")
		}
	})
	return log, done
}
func processClient(t *testing.T, role string) *http.Client {
	t.Helper()
	tls, err := identitytls.Client(fixtureTLS(role), "identity")
	if err != nil {
		t.Fatal(err)
	}
	client := servicehttp.Client(tls)
	t.Cleanup(client.CloseIdleConnections)
	return client
}
func processRequest(t *testing.T, client *http.Client, method, endpoint, token string, input, output any) int {
	t.Helper()
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, endpoint, body)
	if err != nil {
		t.Fatal(err)
	}
	// The authenticated BFF supplies this private header after validating its public peer.
	req.Header.Set("X-Client-IP", "192.0.2.10")
	if token != "" {
		req.Header.Set("Authorization", "Session "+token)
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(req)
	if err != nil {
		t.Fatal("actual Identity HTTP request failed", err)
	}
	defer response.Body.Close()
	if output != nil && response.StatusCode >= 200 && response.StatusCode < 300 {
		if err := json.NewDecoder(response.Body).Decode(output); err != nil {
			t.Fatal(err)
		}
	}
	return response.StatusCode
}
func awaitIdentity(t *testing.T, client *http.Client, address string, done <-chan error, log *workerLogBuffer) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		req, _ := http.NewRequestWithContext(t.Context(), "GET", "https://"+address+"/health/live", nil)
		response, err := client.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == 204 {
				return
			}
		}
		select {
		case err := <-done:
			t.Fatal("identity startup failed", err, log.Snapshot())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("identity listener did not become ready", log.Snapshot())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestIdentityRoutedAPIProcess(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_api")
	binary := os.Getenv("MP_TEST_IDENTITY_BINARY")
	if binary == "" {
		t.Skip("actual Identity process fixture required")
	}
	migrationCatalog := processCatalogue(t, fixture, true)
	command := exec.CommandContext(t.Context(), binary, "bootstrap-genesis")
	command.Env = processEnvironment(map[string]string{"MP_SHARD_CATALOG_FILE": migrationCatalog, "MP_RECOVERY_EPOCH": fixture.Epoch})
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatal("actual bootstrap command failed", err, string(output))
	}
	tls := fixtureTLS("identity")
	address := processAddress(t)
	env := map[string]string{
		"MP_SHARD_CATALOG_FILE": processCatalogue(t, fixture, false), "MP_RECOVERY_EPOCH": fixture.Epoch,
		"MP_LISTEN": address, "MP_DIAGNOSTICS_ADDR": processAddress(t), "MP_PUBLIC_ORIGIN": "http://localhost:8080",
		"MP_TLS_CERT_FILE": tls.Certificate, "MP_TLS_KEY_FILE": tls.Key, "MP_TLS_CA_FILE": tls.CA,
		"MP_KEYS_FILE": processKeys(t), "MP_SIGNING_KEY_FILE": processSigner(t), "MP_SIGNING_KEY_ID": "process",
		"MP_DATABASE_MAX_CONNS_PER_SHARD": "4",
	}
	client := processClient(t, "web-bff")
	apiLog, apiDone := identityProcess(t, env)
	awaitIdentity(t, client, address, apiDone, apiLog)
	workerEnv := map[string]string{}
	for k, v := range env {
		workerEnv[k] = v
	}
	delete(workerEnv, "MP_SIGNING_KEY_FILE")
	delete(workerEnv, "MP_SIGNING_KEY_ID")
	workerEnv["MP_DIAGNOSTICS_ADDR"] = processAddress(t)
	refs := make(chan adminwire.CommandReference, 1)
	for role, variable := range map[string]string{"memories": "MP_MEMORIES_URL", "media": "MP_MEDIA_URL", "archives": "MP_ARCHIVES_URL", "discovery": "MP_DISCOVERY_URL", "privacy-journal": "MP_JOURNAL_URL"} {
		workerEnv[variable] = workerPeer(t, role, refs)
	}
	smtp, messages := smtpFixture(t)
	workerEnv["MP_SMTP_ADDR"] = smtp
	workerEnv["MP_SMTP_ALLOW_PLAINTEXT"] = "true"
	workerEnv["MP_ENVIRONMENT"] = "development"
	workerEnv["MP_MAIL_FROM"] = "noreply@example.test"
	workerEnv["MP_NATS_URL"] = testkit.Endpoint(t, "MP_TEST_NATS_URL", "tls").String()
	identityWorkerBroker(t, env["MP_RECOVERY_EPOCH"])
	workerLog, workerDone := identityProcess(t, workerEnv, "worker")
	base := "https://" + address
	registration := identity.Registration{Email: "process_runtime@example.test", Handle: "process_runtime", DisplayName: "Actual process", Password: routedPassword, Locale: "ru"}
	if status := processRequest(t, client, "POST", base+"/internal/v1/auth/register", "", registration, nil); status != 202 {
		t.Fatal("actual registration", status, apiLog.Snapshot())
	}
	var message string
	select {
	case message = <-messages:
	case err := <-workerDone:
		t.Fatal("actual worker stopped", err, workerLog.Snapshot())
	case <-time.After(35 * time.Second):
		t.Fatal("actual worker did not deliver verification mail", workerLog.Snapshot())
	}
	mail, err := email.ReadMessage(strings.NewReader(message))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(quotedprintable.NewReader(mail.Body))
	if err != nil {
		t.Fatal(err)
	}
	var token string
	for _, word := range strings.Fields(string(raw)) {
		parsed, err := url.Parse(strings.Trim(word, `<>"'`))
		if err != nil {
			continue
		}
		fragment, err := url.ParseQuery(parsed.Fragment)
		if err == nil && fragment.Get("token") != "" {
			token = fragment.Get("token")
			break
		}
	}
	if token == "" {
		t.Fatal("delivered verification token absent")
	}
	if status := processRequest(t, client, "POST", base+"/internal/v1/auth/verify-email", "", map[string]string{"token": token, "password": routedPassword}, nil); status != 204 {
		t.Fatal("actual verification", status, apiLog.Snapshot())
	}
	var login struct {
		Token string        `json:"token"`
		User  identity.User `json:"user"`
	}
	if status := processRequest(t, client, "POST", base+"/internal/v1/auth/login", "", map[string]string{"email": registration.Email, "password": registration.Password}, &login); status != 200 || login.Token == "" {
		t.Fatal("actual login", status, apiLog.Snapshot())
	}
	if status := processRequest(t, client, "POST", base+"/internal/v1/auth/session", login.Token, nil, nil); status != 200 {
		t.Fatal("actual signed session", status)
	}
	// Prepare an independent B-owned read for the later physical-failure phase.
	catalog, _, err := shards.Load(env["MP_SHARD_CATALOG_FILE"])
	if err != nil {
		t.Fatal(err)
	}
	owner := "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93"
	route, _ := catalog.Owner(owner)
	if route.ShardID != "shard-b" {
		t.Fatal("healthy owner fixture not on B")
	}
	db, err := pgx.Connect(t.Context(), fixture.Nodes[1].AdminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	if _, err := db.Exec(t.Context(), `INSERT INTO app.users(id,email_normalized,handle,display_name,state) VALUES($1,'process_healthy@example.test','process_healthy','Healthy B','ACTIVE')`, owner); err != nil {
		t.Fatal(err)
	}
	t.Log("Actual Identity binary ran bootstrap, API and worker; distinct CSRF/mail keys, mTLS provisioning, delivered mail, verification, login and signed-session HTTP all passed")
}

func TestIdentityAPIProcessWithUnrelatedPausedPrimary(t *testing.T) {
	fixture := testkit.SQLShards(t, "mp_identity_api")
	tls := fixtureTLS("identity")
	address := processAddress(t)
	env := map[string]string{"MP_SHARD_CATALOG_FILE": processCatalogue(t, fixture, false), "MP_RECOVERY_EPOCH": fixture.Epoch,
		"MP_LISTEN": address, "MP_DIAGNOSTICS_ADDR": processAddress(t), "MP_PUBLIC_ORIGIN": "http://localhost:8080",
		"MP_TLS_CERT_FILE": tls.Certificate, "MP_TLS_KEY_FILE": tls.Key, "MP_TLS_CA_FILE": tls.CA, "MP_KEYS_FILE": processKeys(t), "MP_SIGNING_KEY_FILE": processSigner(t), "MP_SIGNING_KEY_ID": "process"}
	client := processClient(t, "operator")
	log, done := identityProcess(t, env)
	awaitIdentity(t, client, address, done, log)
	started := time.Now()
	if status := processRequest(t, client, "GET", "https://"+address+"/internal/v1/accounts/adfc0d35-6c8a-40b3-a994-ce91a4ad7e93/status", "", nil, nil); status != 200 {
		t.Fatal("actual API startup/read depended on A", status, log.Snapshot())
	}
	t.Logf("Actual Identity process started and served healthy B in %s with A physically paused", time.Since(started))
}
