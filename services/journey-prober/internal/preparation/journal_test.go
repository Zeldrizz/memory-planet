package preparation

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/publicapi"
)

func journalClient(t *testing.T, actor string, handler http.HandlerFunc) *publicapi.Client {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/auth/login" {
			http.SetCookie(w, &http.Cookie{Name: "__Host-probe", Value: "private", Secure: true, HttpOnly: true, Path: "/"})
			json.NewEncoder(w).Encode(publicapi.Session{User: publicapi.User{ID: actor, Handle: "control", State: "ACTIVE"}, CSRF: "csrf", Expires: time.Now().Add(time.Hour)})
			return
		}
		handler(w, r)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client, err := publicapi.New(publicapi.Options{Origin: server.URL, Roots: roots, Credentials: publicapi.Credentials{Email: "control@example.test", Password: "private", UserID: actor}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	if err = client.Authenticate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return client
}

func TestInterruptedCommandKeepsBodyKeyAndIfMatchAcrossReopen(t *testing.T) {
	actor := uuid.NewString()
	namespace := uuid.New()
	path := filepath.Join(t.TempDir(), "prepare.db")
	var mu sync.Mutex
	calls := 0
	var originalBody, originalKey, originalETag string
	client := journalClient(t, actor, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		raw, _ := io.ReadAll(r.Body)
		if calls == 1 {
			originalBody = string(raw)
			originalKey = r.Header.Get("Idempotency-Key")
			originalETag = r.Header.Get("If-Match")
			w.WriteHeader(503)
			return
		}
		if string(raw) != originalBody || r.Header.Get("Idempotency-Key") != originalKey || r.Header.Get("If-Match") != originalETag {
			t.Error("unknown command changed its identity")
		}
		w.WriteHeader(201)
		io.WriteString(w, `{"id":"saved"}`)
	})
	journal, err := openJournal(path, "binding", namespace)
	if err != nil {
		t.Fatal(err)
	}
	var output map[string]string
	if err = journal.do(t.Context(), client, "baseline-create", "POST", "/api/v1/memories", map[string]string{"title": "frozen"}, `"version:1"`, 201, &output); err == nil {
		t.Fatal("expected unavailable reply")
	}
	journal.db.Close()
	journal, err = openJournal(path, "binding", namespace)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.db.Close()
	if err = journal.do(t.Context(), client, "baseline-create", "POST", "/api/v1/memories", map[string]string{"title": "frozen"}, `"version:2"`, 201, &output); err != nil {
		t.Fatal(err)
	}
	if output["id"] != "saved" || calls != 2 {
		t.Fatal("lost exact replay result")
	}
	if err = journal.do(t.Context(), client, "baseline-create", "POST", "/api/v1/memories", map[string]string{"title": "frozen"}, `"version:3"`, 201, &output); err != nil || calls != 2 {
		t.Fatal("repeated successful preparation sent another command", err)
	}
	if err = journal.do(t.Context(), client, "baseline-create", "POST", "/api/v1/memories", map[string]string{"title": "changed"}, "", 201, &output); !errors.Is(err, ErrState) {
		t.Fatal("changed frozen body accepted", err)
	}
}

func TestExpiredUnknownPreparationDoesNotSendAnotherCreation(t *testing.T) {
	actor := uuid.NewString()
	calls := 0
	client := journalClient(t, actor, func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(503) })
	journal, err := openJournal(filepath.Join(t.TempDir(), "prepare.db"), "binding", uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	defer journal.db.Close()
	base := time.Now()
	journal.now = func() time.Time { return base }
	if err = journal.do(t.Context(), client, "create", "POST", "/api/v1/tags", map[string]string{"name": "control"}, "", 201, new(any)); err == nil {
		t.Fatal("expected lost reply")
	}
	journal.now = func() time.Time { return base.Add(24 * time.Hour) }
	if err = journal.do(t.Context(), client, "create", "POST", "/api/v1/tags", map[string]string{"name": "control"}, "", 201, new(any)); !errors.Is(err, ErrExpired) || calls != 1 {
		t.Fatal("expired key caused another request", err, calls)
	}
}

func TestPreparationJournalCannotMoveToAnotherConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prepare.db")
	namespace := uuid.New()
	journal, err := openJournal(path, "original", namespace)
	if err != nil {
		t.Fatal(err)
	}
	journal.db.Close()
	if other, err := openJournal(path, "different", namespace); !errors.Is(err, ErrBinding) {
		if other != nil {
			other.db.Close()
		}
		t.Fatal("changed target accepted", err)
	}
}

func TestCanceledPreparationCannotPublishOutput(t *testing.T) {
	actor := uuid.NewString()
	client := journalClient(t, actor, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected request") })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := client.Authenticate(ctx); err == nil {
		t.Fatal("canceled preparation kept running")
	}
}
