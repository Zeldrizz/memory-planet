//go:build integration

package postgres_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime/quotedprintable"
	"net"
	"net/http"
	"net/http/httptest"
	email "net/mail"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/config"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/worker"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func fixtureTLS(role string) identitytls.Files {
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", role)
	return identitytls.Files{Certificate: filepath.Join(directory, "cert.pem"), Key: filepath.Join(directory, "key.pem"), CA: filepath.Join(directory, "ca.pem")}
}

func workerPeer(t *testing.T, role string) string {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, err := identitytls.Identity(r.TLS)
		if err != nil || caller != "identity" {
			w.WriteHeader(403)
			return
		}
		if (role == "memories" || role == "media") && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/provision") {
			var command wire.ProvisionCommand
			if err := json.NewDecoder(r.Body).Decode(&command); err != nil || !strings.Contains(r.URL.Path, "/"+command.OwnerID+"/") || command.Generation != 1 {
				w.WriteHeader(400)
				return
			}
			w.WriteHeader(204)
			return
		}
		w.WriteHeader(404)
	}))
	tls, err := identitytls.Server(fixtureTLS(role))
	if err != nil {
		t.Fatal(err)
	}
	server.TLS = tls
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

func smtpFixture(t *testing.T) (string, <-chan string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	messages := make(chan string, 1)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
				reader := bufio.NewReader(conn)
				_, _ = io.WriteString(conn, "220 local.memoryplanet.test ESMTP\r\n")
				var body strings.Builder
				data := false
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
					if data {
						if line == "." {
							data = false
							_, _ = io.WriteString(conn, "250 message accepted\r\n")
							select {
							case messages <- body.String():
							default:
							}
							continue
						}
						if body.Len() > 65536 {
							return
						}
						body.WriteString(strings.TrimPrefix(line, "."))
						body.WriteString("\r\n")
						continue
					}
					switch {
					case strings.HasPrefix(line, "EHLO"), strings.HasPrefix(line, "HELO"):
						_, _ = io.WriteString(conn, "250-local.memoryplanet.test\r\n250 SIZE 65536\r\n")
					case line == "DATA":
						data = true
						body.Reset()
						_, _ = io.WriteString(conn, "354 send message\r\n")
					case line == "QUIT":
						_, _ = io.WriteString(conn, "221 closing\r\n")
						return
					default:
						_, _ = io.WriteString(conn, "250 OK\r\n")
					}
				}
			}()
		}
	}()
	return listener.Addr().String(), messages
}

func TestIdentityRoutedWorkerRuntime(t *testing.T) {
	f := registrationDatabaseFor(t, "mp_identity_worker")
	for role, variable := range map[string]string{"memories": "MP_MEMORIES_URL", "media": "MP_MEDIA_URL", "archives": "MP_ARCHIVES_URL", "discovery": "MP_DISCOVERY_URL", "privacy-journal": "MP_JOURNAL_URL"} {
		t.Setenv(variable, workerPeer(t, role))
	}
	address, messages := smtpFixture(t)
	t.Setenv("MP_SMTP_ADDR", address)
	t.Setenv("MP_SMTP_ALLOW_PLAINTEXT", "true")
	t.Setenv("MP_ENVIRONMENT", "development")
	t.Setenv("MP_MAIL_FROM", "noreply@example.test")
	t.Setenv("MP_SMTP_USER", "")
	t.Setenv("MP_SMTP_PASSWORD", "")
	t.Setenv("MP_NATS_URL", testkit.Endpoint(t, "MP_TEST_NATS_URL", "tls").String())
	cfg := config.Config{Epoch: f.epoch, TLS: fixtureTLS("identity"), Keys: config.Keys{CSRF: routingKeys(), Mail: routingKeys(), Journal: routingKeys()}}
	ctx, cancel := context.WithCancel(f.ctx)
	finished := make(chan struct{})
	var runtimeErr error
	go func() {
		runtimeErr = worker.RunRouted(ctx, cfg, f.repo, slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(finished)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-finished:
			if runtimeErr != nil {
				t.Error("worker runtime failed", runtimeErr)
			}
		case <-time.After(12 * time.Second):
			t.Error("worker runtime did not stop")
		}
	})
	// API and worker run in different pods with independent bounded pools.
	// Keep both pools at one connection per shard instead of hiding contention
	// by increasing the test pool or retrying failed user requests.
	_, apiRouter := identityRouter(t, testkit.SQLShards(t, "mp_identity_worker"))
	apiRepo, err := postgres.NewRoutedRepository(apiRouter, routingKeys())
	if err != nil {
		t.Fatal(err)
	}
	auth, err := identity.NewService(apiRepo, routingKeys(), routingKeys(), "http://localhost:8080")
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if err := auth.Register(f.ctx, identity.Registration{Email: "worker_runtime@example.test", Handle: "worker_runtime", DisplayName: "Worker runtime", Password: routedPassword, Locale: "ru"}); err != nil {
		t.Fatal(err)
	}
	var raw string
	select {
	case raw = <-messages:
	case <-finished:
		t.Fatal("worker stopped before mail delivery", runtimeErr)
	case <-time.After(35 * time.Second):
		t.Fatal("asynchronous registration/provisioning/mail timed out")
	}
	mail, err := email.ReadMessage(strings.NewReader(raw))
	if err != nil {
		t.Fatal("SMTP message malformed", err)
	}
	body, err := io.ReadAll(io.LimitReader(quotedprintable.NewReader(mail.Body), 65536))
	if err != nil {
		t.Fatal(err)
	}
	index := strings.Index(string(body), "#token=")
	if index < 0 {
		t.Fatal("verification link absent from actual SMTP message")
	}
	token := strings.Fields(string(body)[index+len("#token="):])[0]
	if err := auth.Verify(f.ctx, token, routedPassword); err != nil {
		t.Fatal("delivered owner-bound verification token invalid", err)
	}
	login, err := auth.Login(f.ctx, "worker_runtime@example.test", routedPassword)
	if err != nil {
		t.Fatal("provisioned verified user could not log in", err)
	}
	session, _, err := auth.Authenticate(f.ctx, login.Token)
	if err != nil {
		t.Fatal(err)
	}
	bucket, _ := shards.OwnerBucket(session.User.ID)
	admin := f.admins[f.node(bucket)]
	deadline := time.Now().Add(10 * time.Second)
	for {
		var ready bool
		err := admin.QueryRow(f.ctx, `SELECT
   EXISTS(SELECT 1 FROM app.users WHERE id=$1 AND provisioned_at IS NOT NULL AND state='ACTIVE')
   AND EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND kind='MAIL' AND state='SUCCEEDED' AND sensitive_payload_encrypted IS NULL)
   AND (SELECT count(*)>=2 AND bool_and(dispatched_at IS NOT NULL) FROM runtime.outbox WHERE owner_id=$1)`, session.User.ID).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker receipts or broker acknowledgements not persisted")
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-finished:
			t.Fatal("worker exited", runtimeErr)
		}
	}
	t.Logf("Actual routed worker completed durable registration, mTLS provisioning callbacks, SMTP delivery, verification/login and NATS outbox in %s", time.Since(started))
}
