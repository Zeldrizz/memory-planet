package scenario

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

// A protocol fixture isolates failure/recovery branches. The native integration
// suite separately executes the same production functions on actual services.
type mutationHTTP struct {
	mu                           sync.Mutex
	owner, reader                string
	card                         memoryCard
	createFailure, quotaFailure  bool
	creates, admissions, deletes int
	creationKeys                 []string
	frozen                       []byte
	privateID                    string
	operationID                  string
	extra                        []summary
}

func (h *mutationHTTP) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/api/v1/auth/login" {
		var in map[string]string
		json.NewDecoder(r.Body).Decode(&in)
		id := h.owner
		if in["email"] == "reader@example.test" {
			id = h.reader
		}
		http.SetCookie(w, &http.Cookie{Name: "__Host-probe", Value: id, Secure: true, HttpOnly: true, Path: "/"})
		json.NewEncoder(w).Encode(publicapi.Session{User: publicapi.User{ID: id, State: "ACTIVE"}, CSRF: "csrf", Expires: time.Now().Add(time.Hour)})
		return
	}
	switch {
	case r.Method == "GET" && r.URL.Path == "/api/v1/access-categories/"+h.privateID:
		json.NewEncoder(w).Encode(category{ID: h.privateID, Private: true, Version: 1, Groups: []string{}})
	case r.Method == "POST" && r.URL.Path == "/api/v1/memories":
		h.creates++
		h.creationKeys = append(h.creationKeys, r.Header.Get("Idempotency-Key"))
		raw, _ := io.ReadAll(r.Body)
		if h.frozen == nil {
			h.frozen = raw
			var in draftInput
			json.Unmarshal(raw, &in)
			h.card = memoryCard{ID: uuid.NewString(), OwnerID: h.owner, Title: in.Title, Body: in.Body, CategoryID: in.CategoryID, Tags: in.Tags, Version: 1, State: "DRAFT"}
		} else if string(raw) != string(h.frozen) {
			w.WriteHeader(409)
			return
		}
		if h.createFailure {
			h.createFailure = false
			w.WriteHeader(503)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"memory:%s:%d"`, h.card.ID, h.card.Version))
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(h.card)
	case r.Method == "GET" && r.URL.Path == "/api/v1/me/storage":
		if h.quotaFailure {
			w.WriteHeader(503)
			return
		}
		json.NewEncoder(w).Encode(pending.Quota{})
	case r.Method == "POST" && r.URL.Path == "/api/v1/memories/"+h.card.ID+"/uploads":
		h.admissions++
		w.WriteHeader(503)
	case r.Method == "GET" && r.URL.Path == "/api/v1/memories/"+h.card.ID:
		if h.card.State == "TRASHED" || h.card.State == "PURGED" {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(404)
			io.WriteString(w, "{}")
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"memory:%s:%d"`, h.card.ID, h.card.Version))
		json.NewEncoder(w).Encode(h.card)
	case r.Method == "DELETE":
		h.deletes++
		h.card.State = "TRASHED"
		h.card.Version++
		w.WriteHeader(202)
		io.WriteString(w, "{}")
	case r.Method == "GET" && r.URL.Path == "/api/v1/memories":
		rows := []summary{}
		if h.card.State == "TRASHED" && r.URL.Query().Get("state") == "trashed" {
			rows = append(rows, summary{ID: h.card.ID, Owner: h.owner, Title: h.card.Title, State: "TRASHED", Version: h.card.Version})
		}
		rows = append(rows, h.extra...)
		json.NewEncoder(w).Encode(map[string]any{"items": rows})
	case r.Method == "POST" && r.URL.Path == "/api/v1/memories/"+h.card.ID+"/purge":
		h.card.State = "PURGED"
		h.card.Version++
		w.WriteHeader(202)
		json.NewEncoder(w).Encode(h.operation())
	case r.Method == "GET" && r.URL.Path == "/api/v1/operations/"+h.operationID:
		json.NewEncoder(w).Encode(h.operation())
	default:
		w.WriteHeader(500)
	}
}
func (h *mutationHTTP) operation() operation {
	yes := true
	return operation{ID: h.operationID, Owner: "memories", State: "DURABLE", Effective: &yes}
}
func mutationFixture(t *testing.T) (*Mutations, *mutationHTTP, func() *Mutations) {
	t.Helper()
	b := sampleBaseline()
	readerID := uuid.NewString()
	h := &mutationHTTP{owner: b.OwnerID, reader: readerID, operationID: uuid.NewString()}
	server := httptest.NewUnstartedServer(h)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client := func(id, email string) *publicapi.Client {
		c, err := publicapi.New(publicapi.Options{Origin: server.URL, Roots: roots, Credentials: publicapi.Credentials{UserID: id, Email: email, Password: "private"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	owner, reader := client(b.OwnerID, "owner@example.test"), client(readerID, "reader@example.test")
	f := MutationFixture{Version: 1, Namespace: b.Namespace, OwnerID: b.OwnerID, ReaderID: readerID, TagID: uuid.NewString(), PrivateCategoryID: uuid.NewString(), AccessCategoryID: uuid.NewString(), GroupID: uuid.NewString(), AccessRecord: Record{ID: uuid.NewString(), Title: "Access probe " + b.Namespace, Body: "saved", Point: b.Records[0].Point}}
	h.privateID = f.PrivateCategoryID
	path := filepath.Join(t.TempDir(), "mutations.db")
	clock := journey.SlotStart(time.Now()).Add(time.Second)
	open := func() *Mutations {
		m, err := OpenMutations(path, owner, reader, b, f)
		if err != nil {
			t.Fatal(err)
		}
		m.now = func() time.Time { return clock }
		return m
	}
	m := open()
	t.Cleanup(func() { m.Close() })
	reopen := func() *Mutations {
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		m = open()
		return m
	}
	return m, h, reopen
}
func TestUnknownCreationReplyIsCleanedAfterRestartWithExactKey(t *testing.T) {
	m, h, reopen := mutationFixture(t)
	h.createFailure = true
	out, err := m.Run(t.Context(), journey.Publish, journey.SlotStart(m.now()))
	if err == nil || out.Success || !out.Measured || h.creates != 1 {
		t.Fatal("failed action retried or accepted", out, err)
	}
	saved, err := m.Pending(journey.Publish)
	if err != nil || saved == nil || saved.MemoryID != "" {
		t.Fatal("unknown admission was not retained", err)
	}
	expected := saved.Key("create")
	m = reopen()
	if _, err = m.Run(t.Context(), journey.Publish, journey.SlotStart(m.now())); !errors.Is(err, pending.ErrPending) {
		t.Fatal("started new mutation on recovery", err)
	}
	if _, err = m.Reconcile(t.Context(), journey.Publish); !errors.Is(err, pending.ErrPending) {
		t.Fatal("expected physical postcondition check", err)
	}
	closed, err := m.Reconcile(t.Context(), journey.Publish)
	if err != nil || !closed.Closed || closed.Outcome.Success || h.creates != 2 || h.creationKeys[0] != expected || h.creationKeys[1] != expected {
		t.Fatal("unknown effect was duplicated or turned into success", err)
	}
	if err = m.Release(*closed); err != nil {
		t.Fatal(err)
	}
}
func TestQuota503NeverMeansSuccessfulCleanup(t *testing.T) {
	m, h, _ := mutationFixture(t)
	out, err := m.Run(t.Context(), journey.Upload, journey.SlotStart(m.now()))
	if err == nil || out.Success || !out.Measured || h.admissions != 1 {
		t.Fatal("upload admission failure retried or accepted", err)
	}
	h.quotaFailure = true
	if _, err = m.Reconcile(t.Context(), journey.Upload); !errors.Is(err, pending.ErrPending) {
		t.Fatal(err)
	}
	p, err := m.Reconcile(t.Context(), journey.Upload)
	var failure *publicapi.Error
	if !errors.As(err, &failure) || failure.Status != 503 || p.Closed {
		t.Fatal("missing quota became zero", err)
	}
	if err = m.Release(*p); !errors.Is(err, pending.ErrPending) {
		t.Fatal("released unresolved file work", err)
	}
	h.quotaFailure = false
	p, err = m.Reconcile(t.Context(), journey.Upload)
	if err != nil || !p.Closed || p.Outcome.Success {
		t.Fatal("cleanup failed or changed measured failure", err)
	}
}
func TestExpiredCreationKeyIsNotReplayed(t *testing.T) {
	m, h, _ := mutationFixture(t)
	created := m.now().Add(-48 * time.Hour)
	p := pending.Plan{Scenario: journey.Publish, Nonce: uuid.NewString(), Slot: journey.SlotStart(created), Created: created}
	p.Draft = m.newDraft(p)
	if err := m.state.Begin(&p); err != nil {
		t.Fatal(err)
	}
	closed, err := m.Reconcile(t.Context(), journey.Publish)
	if err != nil || !closed.Closed || closed.Outcome == nil || closed.Outcome.Success || h.creates != 0 || h.deletes != 0 {
		t.Fatal("expired key caused another creation", err)
	}
}
func TestCleanupRefusesUnrelatedContent(t *testing.T) {
	m, h, _ := mutationFixture(t)
	h.createFailure = true
	if _, err := m.Run(t.Context(), journey.Publish, journey.SlotStart(m.now())); err == nil {
		t.Fatal("expected injected failure")
	}
	p, _ := m.Pending(journey.Publish)
	p.MemoryID = h.card.ID
	if err := m.state.Save(p); err != nil {
		t.Fatal(err)
	}
	h.card.Title = "unrelated data"
	if _, err := m.Reconcile(context.Background(), journey.Publish); !errors.Is(err, ErrResponse) {
		t.Fatal("unrelated record accepted", err)
	}
	if h.deletes != 0 {
		t.Fatal("deleted unrelated data")
	}
}
