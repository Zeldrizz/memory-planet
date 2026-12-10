package archive

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"memoryplanet/platform/journey"
)

func TestSignedTLSArchiveAndIndependentRestore(t *testing.T) {
	var mu sync.Mutex
	objects := map[string][]byte{}
	var requests int
	fail := false
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		requests++
		if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Error("unsigned or insecure request")
		}
		if fail {
			w.WriteHeader(503)
			return
		}
		switch r.Method {
		case "PUT":
			if r.Header.Get("If-None-Match") != "*" {
				t.Error("backup write may replace an existing key")
				w.WriteHeader(403)
				return
			}
			if _, exists := objects[r.URL.Path]; exists {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			raw, _ := io.ReadAll(io.LimitReader(r.Body, limit+1))
			objects[r.URL.Path] = raw
			w.Header().Set("ETag", `"snapshot"`)
		case "GET":
			raw, ok := objects[r.URL.Path]
			if !ok {
				w.WriteHeader(404)
				return
			}
			_, _ = w.Write(raw)
		default:
			w.WriteHeader(405)
		}
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	config := Config{Endpoint: server.URL, Region: "test", Bucket: "annual-backups", AccessKey: "access", SecretKey: "private", PathStyle: true}
	store, err := New(config, strings.Repeat("a", 64), roots)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.now = func() time.Time { return time.Unix(1, 2) }
	live := filepath.Join(t.TempDir(), "live.db")
	ledger, err := journey.Open(live)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ledger.Export()
	if err != nil {
		t.Fatal(err)
	}
	if err = ledger.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(live); err != nil {
		t.Fatal(err)
	}
	key, err := store.Save(context.Background(), raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Save(context.Background(), raw); err == nil {
		t.Fatal("backup collision overwrote an existing archive")
	}
	target := filepath.Join(t.TempDir(), "new.db")
	if err = store.Restore(context.Background(), key, target); err != nil {
		t.Fatal(err)
	}
	restored, err := journey.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	snapshot, err := restored.Snapshot()
	if err != nil || len(snapshot.Annual) != 6 {
		t.Fatalf("invalid restored history: %v", err)
	}
	mu.Lock()
	count := requests
	fail = true
	mu.Unlock()
	if _, err = store.Save(context.Background(), raw); err == nil {
		t.Fatal("accepted failed upload")
	}
	mu.Lock()
	if requests != count+1 {
		t.Error("unexpected automatic retry")
	}
	fail = false
	mu.Unlock()
	if store.Restore(context.Background(), strings.Replace(key, strings.Repeat("a", 64), strings.Repeat("b", 64), 1), filepath.Join(t.TempDir(), "bad.db")) == nil {
		t.Fatal("accepted another control scope")
	}
	mu.Lock()
	path := "/" + config.Bucket + "/" + key
	objects[path] = append(objects[path], 'x')
	mu.Unlock()
	if store.Restore(context.Background(), key, filepath.Join(t.TempDir(), "bad.db")) == nil {
		t.Fatal("accepted corrupt archive")
	}
}

func TestArchiveRejectsUntrustedConfiguration(t *testing.T) {
	for _, endpoint := range []string{"http://backup.test", "https://user:password@backup.test", "https://backup.test/path", "https://backup.test?token=x", "https://backup.test#secret", "https://backup.test?"} {
		if _, err := New(Config{Endpoint: endpoint, Region: "test", Bucket: "backups", AccessKey: "key", SecretKey: "secret"}, strings.Repeat("a", 64), nil); err == nil {
			t.Fatalf("accepted %s", endpoint)
		}
	}
}
