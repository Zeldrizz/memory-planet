//go:build integration

package postgres_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"io"
	"log/slog"
	adminwire "memoryplanet/contracts/administration"
	"memoryplanet/platform/events"
	"mime/quotedprintable"
	"net"
	"net/http"
	"net/http/httptest"
	email "net/mail"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/config"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/worker"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/shards"
	"memoryplanet/platform/testkit"
)

func fixtureTLS(role string) identitytls.Files {
	directory := filepath.Join(os.Getenv("MP_FIXTURE_DIR"), "pki", role)
	return identitytls.Files{Certificate: filepath.Join(directory, "cert.pem"), Key: filepath.Join(directory, "key.pem"), CA: filepath.Join(directory, "ca.pem")}
}

func workerPeer(t *testing.T, role string, quotas chan<- adminwire.CommandReference) string {
	return workerPeerWithQuotaMode(t, role, quotas, &atomic.Bool{})
}

func workerPeerWithQuotaMode(t *testing.T, role string, quotas chan<- adminwire.CommandReference, acceptOnly *atomic.Bool) string {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, err := identitytls.Identity(r.TLS)
		if err != nil || caller != "identity" {
			w.WriteHeader(403)
			return
		}
		if role == "media" && r.Method == "POST" && r.URL.Path == "/internal/v1/admin/quota-commands" {
			var ref adminwire.CommandReference
			if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&ref); err != nil {
				w.WriteHeader(400)
				return
			}
			actor, actorErr := uuid.Parse(ref.ActorID)
			command, commandErr := uuid.Parse(ref.ID)
			if actorErr != nil || actor == uuid.Nil || actor.String() != ref.ActorID ||
				commandErr != nil || command == uuid.Nil || command.String() != ref.ID || len(ref.BindingHash) != 32 {
				w.WriteHeader(400)
				return
			}
			select {
			case quotas <- ref:
			default:
			}
			if acceptOnly.Load() {
				_ = servicehttp.JSON(w, 202, adminwire.AcceptedQuota(ref))
				return
			}
			previous, current := int64(1<<30), int64(2<<30)
			_ = servicehttp.JSON(w, 200, adminwire.CompletedQuota(ref, adminwire.Receipt{CommandID: ref.ID, BindingHash: ref.BindingHash, PreviousLimitBytes: &previous, LimitBytes: &current}))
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

// Every standalone worker fixture must provision operator-owned stream topology.
// Depending on an earlier Discovery test hides missing deployment prerequisites.
func identityWorkerBroker(t *testing.T, epoch string) {
	t.Helper()
	transport, err := identitytls.Client(fixtureTLS("operator"), "nats")
	if err != nil {
		t.Fatal(err)
	}
	connection, js, err := events.Connect(testkit.Endpoint(t, "MP_TEST_NATS_URL", "tls").String(), nats.Secure(transport), nats.CustomInboxPrefix("_INBOX.operator"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(connection.Close)
	if _, err = events.ConfigureStream(t.Context(), js, epoch, events.StreamPolicy{Replicas: 1, MaxBytes: 128 << 20}); err != nil {
		t.Fatal(err)
	}
}

func TestIdentityRoutedWorkerRuntime(t *testing.T) {
	f := registrationDatabaseWithPoolSize(t, "mp_identity_worker", shards.DefaultOptions().MaxConnsPerShard)
	identityWorkerBroker(t, f.epoch)
	windows, err := f.catalog.Windows(64)
	if err != nil {
		t.Fatal(err)
	}
	// One scheduling cycle can visit every window with a 200 ms lead
	// deadline and a 200 ms error delay. This is a functional test wait,
	// not an HTTP latency/SLO assertion or a change to worker timeouts.
	scanBudget := time.Duration(len(windows)) * 400 * time.Millisecond
	quotaReferences := make(chan adminwire.CommandReference, 1)
	var acceptOnly atomic.Bool
	for role, variable := range map[string]string{"memories": "MP_MEMORIES_URL", "media": "MP_MEDIA_URL", "archives": "MP_ARCHIVES_URL", "discovery": "MP_DISCOVERY_URL", "privacy-journal": "MP_JOURNAL_URL"} {
		t.Setenv(variable, workerPeerWithQuotaMode(t, role, quotaReferences, &acceptOnly))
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
	// Persist an operator command before starting the actual worker. The API
	// sees a target fence; the durable job must finish without a client retry.
	operatorTarget, _ := accountAdminOwner(t, f, 1, false)
	operatorCommand := roleCommand(t, f, 0, operatorTarget)
	operatorBucket, _ := shards.OwnerBucket(operatorTarget)
	if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, operatorBucket); err != nil {
		t.Fatal(err)
	}
	if out, err := f.repo.OperatorRole(f.ctx, operatorCommand); fault.Code(err) != "dependency_unavailable" || out.UserID != "" {
		t.Fatal("operator admission did not remain durable", out, err)
	}
	if _, err := f.admins[1].Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, operatorBucket); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	finished := make(chan struct{})
	var runtimeErr error
	var workerLog workerLogBuffer
	go func() {
		runtimeErr = worker.RunRouted(ctx, cfg, f.repo, slog.New(slog.NewJSONHandler(&workerLog, &slog.HandlerOptions{Level: slog.LevelWarn})))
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
	// API and worker have separate pools with the production default. Dedicated
	// routing/outbox tests retain a one-connection limit for transaction reuse,
	// admission overflow and publication-without-an-open-SQL-transaction checks.
	_, apiRouter := identityRouterWithPoolSize(t, testkit.SQLShards(t, "mp_identity_worker"), shards.DefaultOptions().MaxConnsPerShard)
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
		t.Fatalf("asynchronous registration/provisioning/mail timed out; router: %s; classified warnings: %s", workerRouterState(f.router), workerLog.Snapshot())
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
	if _, err := admin.Exec(f.ctx, `INSERT INTO app.account_administrators(user_id,principal) VALUES($1,'fixture')`, session.User.ID); err != nil {
		t.Fatal(err)
	}
	quota := quotaCommand(session.User.ID, session.ID, "")
	quota.Action = "quota.default"
	quota.RouteScope = "PUT /api/v1/admin/storage-policy"
	quota.AuthVersion = session.User.AuthVersion
	admission, err := apiRepo.AdmitAdmin(f.ctx, quota)
	if err != nil {
		t.Fatal("could not admit quota job", err)
	}
	select {
	case ref := <-quotaReferences:
		if ref.ActorID != session.User.ID || ref.ID != admission.ID || !bytes.Equal(ref.BindingHash, admission.BindingHash) {
			t.Fatal("worker lost immutable quota placement")
		}
	case <-finished:
		t.Fatal("worker stopped before quota delivery", runtimeErr)
	case <-time.After(scanBudget + 4*time.Second):
		var state []byte
		_ = admin.QueryRow(f.ctx, `SELECT jsonb_build_object('state',state,'attempts',attempt_count,'error',last_error_code,'ready',available_at<=clock_timestamp(),'owner_bucket',owner_bucket)
 FROM app.jobs WHERE owner_id=$1 AND aggregate_id=$2 AND kind='ADMIN_QUOTA'`, session.User.ID, admission.ID).Scan(&state)
		t.Fatalf("quota job never reached mTLS peer: %s; router: %s; classified warnings: %s", state, workerRouterState(f.router), workerLog.Snapshot())
	}
	deadline := time.Now().Add(scanBudget + 5*time.Second)
	for {
		var ready bool
		err := admin.QueryRow(f.ctx, `SELECT
   EXISTS(SELECT 1 FROM app.users WHERE id=$1 AND provisioned_at IS NOT NULL AND state='ACTIVE')
   AND EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND kind='MAIL' AND state='SUCCEEDED' AND sensitive_payload_encrypted IS NULL)
   AND EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND kind='ADMIN_QUOTA' AND aggregate_id=$2 AND state='SUCCEEDED')
   AND EXISTS(SELECT 1 FROM app.admin_commands WHERE actor_id=$1 AND id=$2 AND state='SUCCEEDED')
   AND (SELECT count(*)=1 FROM app.account_admin_audit WHERE actor_id=$1 AND action='quota.default')
   AND (SELECT count(*)>=2 AND bool_and(dispatched_at IS NOT NULL) FROM runtime.outbox WHERE owner_id=$1)`, session.User.ID, admission.ID).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			if err := f.admins[0].QueryRow(f.ctx, `SELECT
                EXISTS(SELECT 1 FROM app.operator_role_workflows WHERE id=$1 AND state='SUCCEEDED')
                AND EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND aggregate_id=$1 AND kind='OPERATOR_ROLE' AND state='SUCCEEDED')`, operatorCommand.CommandID).Scan(&ready); err != nil {
				t.Fatal(err)
			}
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			var state []byte
			_ = admin.QueryRow(f.ctx, `SELECT jsonb_build_object(
 'mail_done',EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND kind='MAIL' AND state='SUCCEEDED'),
 'quota_state',(SELECT state FROM app.jobs WHERE owner_id=$1 AND kind='ADMIN_QUOTA' AND aggregate_id=$2),
 'quota_error',(SELECT last_error_code FROM app.jobs WHERE owner_id=$1 AND kind='ADMIN_QUOTA' AND aggregate_id=$2),
 'admission_state',(SELECT state FROM app.admin_commands WHERE actor_id=$1 AND id=$2),
 'audit_actions',(SELECT jsonb_agg(action) FROM app.account_admin_audit WHERE actor_id=$1),
 'pending_events',(SELECT jsonb_agg(jsonb_build_object('type',convert_from(envelope,'UTF8')::jsonb->>'type','attempts',attempts,'lease_live',lease_until>clock_timestamp(),'available',available_at<=clock_timestamp())) FROM runtime.outbox WHERE owner_id=$1 AND dispatched_at IS NULL))`, session.User.ID, admission.ID).Scan(&state)
			t.Fatalf("worker receipts or broker acknowledgements not persisted: %s; router: %s; classified warnings: %s", state, workerRouterState(f.router), workerLog.Snapshot())
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-finished:
			t.Fatal("worker exited", runtimeErr)
		}
	}
	// A durable Media acknowledgement finishes dispatch, not the canonical
	// administrative command. No repeated polling consumes delivery attempts.
	acceptOnly.Store(true)
	pending := quotaCommand(session.User.ID, session.ID, "")
	pending.Action, pending.RouteScope = "quota.default", "PUT /api/v1/admin/storage-policy"
	pending.AuthVersion = session.User.AuthVersion
	pendingAdmission, err := apiRepo.AdmitAdmin(f.ctx, pending)
	if err != nil {
		t.Fatal("could not admit pending quota", err)
	}
	select {
	case ref := <-quotaReferences:
		if ref.ID != pendingAdmission.ID || ref.ActorID != session.User.ID || !bytes.Equal(ref.BindingHash, pendingAdmission.BindingHash) {
			t.Fatal("pending handoff lost binding")
		}
	case <-finished:
		t.Fatal("worker stopped before pending handoff", runtimeErr)
	case <-time.After(scanBudget + 4*time.Second):
		t.Fatal("pending handoff not delivered")
	}
	deadline = time.Now().Add(scanBudget + 5*time.Second)
	for {
		var ready bool
		err := admin.QueryRow(f.ctx, `SELECT
          EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND aggregate_id=$2 AND kind='ADMIN_QUOTA' AND state='SUCCEEDED' AND attempt_count=1 AND last_error_code IS NULL)
          AND EXISTS(SELECT 1 FROM app.admin_commands WHERE actor_id=$1 AND id=$2 AND state='ACCEPTED' AND receipt_hash IS NULL)
          AND (SELECT count(*)=1 FROM app.account_admin_audit WHERE actor_id=$1 AND action='quota.default')`, session.User.ID, pendingAdmission.ID).Scan(&ready)
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("dispatch completion confused with business completion")
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-finished:
			t.Fatal("worker exited", runtimeErr)
		}
	}
	previous, current := int64(1<<30), int64(2<<30)
	final := adminwire.Receipt{CommandID: pendingAdmission.ID, BindingHash: pendingAdmission.BindingHash, PreviousLimitBytes: &previous, LimitBytes: &current}
	for range 2 {
		if err := apiRepo.AdminReceiptFor(f.ctx, session.User.ID, final); err != nil {
			t.Fatal("final quota receipt", err)
		}
	}
	var finalOnce bool
	err = admin.QueryRow(f.ctx, `SELECT
      EXISTS(SELECT 1 FROM app.admin_commands WHERE actor_id=$1 AND id=$2 AND state='SUCCEEDED' AND receipt_hash IS NOT NULL)
      AND (SELECT count(*)=2 FROM app.account_admin_audit WHERE actor_id=$1 AND action='quota.default')
      AND EXISTS(SELECT 1 FROM app.jobs WHERE owner_id=$1 AND aggregate_id=$2 AND kind='ADMIN_QUOTA' AND state='SUCCEEDED' AND attempt_count=1)`, session.User.ID, pendingAdmission.ID).Scan(&finalOnce)
	if err != nil || !finalOnce {
		t.Fatal("final receipt was not applied exactly once", err)
	}
	// Leave an accepted account command behind an unavailable target, revoke
	// the author's session, then let the actual runner resume durable work.
	targetNode := 1 - f.node(bucket)
	target, _ := accountAdminOwner(t, f, targetNode, false)
	targetBucket, _ := shards.OwnerBucket(target)
	targetDB := f.admins[targetNode]
	if _, err := targetDB.Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='FENCED' WHERE bucket=$1`, targetBucket); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = targetDB.Exec(context.Background(), `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, targetBucket)
	})
	account := accountAdminCommand(session.User.ID, session, target, 1)
	account.AuthVersion = session.User.AuthVersion
	if result, err := apiRepo.AdmitAdmin(f.ctx, account); fault.Code(err) != "dependency_unavailable" || result.ID != "" {
		t.Fatal("target fence did not leave a durable admission", err)
	}
	accountID := nativeAdminAdmissionID(t, f, f.node(bucket), account)
	if _, err := admin.Exec(f.ctx, `DELETE FROM app.account_administrators WHERE user_id=$1`, session.User.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(f.ctx, `UPDATE app.sessions SET revoked_at=now() WHERE user_id=$1`, session.User.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := targetDB.Exec(f.ctx, `UPDATE runtime.bucket_routes SET state='ACTIVE' WHERE bucket=$1`, targetBucket); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(scanBudget + 5*time.Second)
	for {
		var ready bool
		if err := admin.QueryRow(f.ctx, `SELECT
 EXISTS(SELECT 1 FROM app.admin_commands WHERE id=$1 AND actor_id=$2 AND state='SUCCEEDED')
 AND EXISTS(SELECT 1 FROM app.jobs WHERE aggregate_id=$1 AND owner_id=$2 AND kind='ADMIN_ACCOUNT' AND state='SUCCEEDED')
 AND (SELECT count(*)=1 FROM app.account_admin_audit WHERE actor_id=$2 AND target_id=$3 AND action='account.block')`, accountID, session.User.ID, target).Scan(&ready); err != nil {
			t.Fatal(err)
		}
		if ready {
			status, err := apiRepo.AccountStatus(f.ctx, target)
			if err != nil || !status.Blocked || status.Version != 2 {
				t.Fatal("actual worker lost or repeated target mutation", err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("actual worker did not resume accepted account command; classified warnings: %s", workerLog.Snapshot())
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-finished:
			t.Fatal("worker stopped before account acknowledgement", runtimeErr)
		}
	}
	status, err := apiRepo.Profile(f.ctx, operatorTarget)
	if err != nil || !status.IsAdmin || status.Version != 2 {
		t.Fatal("actual worker did not apply exactly one operator role effect", err)
	}
	t.Logf("Actual routed worker completed operator-role recovery, durable registration, mTLS provisioning/quota callbacks, account-command recovery after session revocation, SMTP delivery, verification/login and NATS outbox in %s", time.Since(started))
}

// Both process output and timeout diagnostics may access this buffer concurrently.
type workerLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *workerLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}
func (b *workerLogBuffer) Snapshot() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func workerRouterState(router *shards.Router) string {
	registry := prometheus.NewRegistry()
	if err := registry.Register(router); err != nil {
		return "metrics unavailable"
	}
	families, err := registry.Gather()
	if err != nil {
		return "metrics unavailable"
	}
	state := map[string]float64{}
	for _, family := range families {
		if family.GetType().String() != "COUNTER" && family.GetType().String() != "GAUGE" {
			continue
		}
		for _, metric := range family.Metric {
			key := family.GetName()
			for _, label := range metric.Label {
				key += "/" + label.GetName() + "=" + label.GetValue()
			}
			if metric.Counter != nil {
				state[key] = metric.Counter.GetValue()
			} else if metric.Gauge != nil {
				state[key] = metric.Gauge.GetValue()
			}
		}
	}
	raw, _ := json.Marshal(state)
	return string(raw)
}
