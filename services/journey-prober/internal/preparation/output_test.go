package preparation

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"memoryplanet/journey-prober/internal/publicapi"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"memoryplanet/journey-prober/internal/scenario"
)

func preparedFixture() scenario.Fixture {
	b := scenario.Baseline{Version: 1, Namespace: uuid.NewString(), OwnerID: uuid.NewString(), TagID: uuid.NewString(), Bounds: scenario.Bounds{West: 69, East: 70, South: 41, North: 42}, Zoom: 13}
	for i := 0; i < scenario.LibraryPageSize; i++ {
		b.Records = append(b.Records, scenario.Record{ID: uuid.NewString(), Title: "control", Body: "saved", Point: scenario.Point{Lon: 69.21, Lat: 41.26}})
	}
	f := scenario.MutationFixture{Version: 1, Namespace: b.Namespace, OwnerID: b.OwnerID, ReaderID: uuid.NewString(), TagID: uuid.NewString(), PrivateCategoryID: uuid.NewString(), AccessCategoryID: uuid.NewString(), GroupID: uuid.NewString(), AccessRecord: scenario.Record{ID: uuid.NewString(), Title: "Access probe " + b.Namespace, Body: "saved", Point: b.Records[0].Point}}
	return scenario.Fixture{Baseline: b, Mutations: f}
}

func TestPreparedOutputIsAtomicAndNeverClobbered(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fixture.json")
	fixture := preparedFixture()
	if err := publishFixture(path, fixture); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadFixture(path)
	if err != nil || loaded.Baseline.Namespace != fixture.Baseline.Namespace {
		t.Fatal("published incomplete fixture", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	fixture.Baseline.Namespace = uuid.NewString()
	if err = publishFixture(path, fixture); !os.IsExist(err) {
		t.Fatal("overwrote a ready fixture", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) {
		t.Fatal("changed existing output", err)
	}
}

func TestReadyFixtureDoesNotTouchMissingServerRecords(t *testing.T) {
	fixture := preparedFixture()
	var unexpected atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v1/auth/login" {
			unexpected.Add(1)
			w.WriteHeader(404)
			return
		}
		var input map[string]string
		json.NewDecoder(r.Body).Decode(&input)
		id := fixture.Baseline.OwnerID
		if input["email"] == "reader@example.test" {
			id = fixture.Mutations.ReaderID
		}
		http.SetCookie(w, &http.Cookie{Name: "__Host-probe", Value: id, Secure: true, HttpOnly: true, Path: "/"})
		json.NewEncoder(w).Encode(publicapi.Session{User: publicapi.User{ID: id, Handle: "control", State: "ACTIVE"}, CSRF: "csrf", Expires: time.Now().Add(time.Hour)})
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client := func(id, email string) *publicapi.Client {
		c, err := publicapi.New(publicapi.Options{Origin: server.URL, Roots: roots, Credentials: publicapi.Credentials{Email: email, Password: "private", UserID: id}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.Close)
		return c
	}
	owner, reader := client(fixture.Baseline.OwnerID, "owner@example.test"), client(fixture.Mutations.ReaderID, "reader@example.test")
	dir := t.TempDir()
	output := filepath.Join(dir, "fixture.json")
	work := filepath.Join(dir, "work.db")
	if err := publishFixture(output, fixture); err != nil {
		t.Fatal(err)
	}
	if err := Prepare(t.Context(), owner, reader, fixture.Baseline.Namespace, work, output); err != nil {
		t.Fatal(err)
	}
	if unexpected.Load() != 0 {
		t.Fatal("completed preparation touched or repaired unavailable records")
	}
	if _, err := os.Stat(work); !os.IsNotExist(err) {
		t.Fatal("ready output started a new preparation journal")
	}
}
