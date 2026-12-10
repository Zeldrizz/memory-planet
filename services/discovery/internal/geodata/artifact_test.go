package geodata

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func archiveFixture(t *testing.T, name string) ([]byte, string) {
	t.Helper()
	var buffer bytes.Buffer
	z := zip.NewWriter(&buffer)
	entry, err := z.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(entry, "city fixture\n"); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buffer.Bytes()
	sha := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sha[:])
}

func tlsArchiveServer(t *testing.T, maximum uint16, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{MaxVersion: maximum}
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client := artifactClient(roots)
	t.Cleanup(client.CloseIdleConnections)
	return server, client
}

func TestFetchPublishesPinnedArtifactAndKeepsPreviousOnFailure(t *testing.T) {
	raw, sha := archiveFixture(t, "cities500.txt")
	server, client := tlsArchiveServer(t, tls.VersionTLS13, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS.Version != tls.VersionTLS13 {
			t.Error("TLS downgrade")
		}
		switch r.URL.Path {
		case "/bad":
			_, _ = w.Write([]byte("truncated"))
		case "/unavailable":
			http.Error(w, "no", http.StatusServiceUnavailable)
		case "/large":
			w.Header().Set("Content-Length", "33554433")
		default:
			_, _ = w.Write(raw)
		}
	}))
	directory := t.TempDir()
	path := filepath.Join(directory, "cities500.zip")
	if err := fetch(context.Background(), client, server.URL+"/ok", sha, path); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"/bad", "/unavailable", "/large"} {
		if err := fetch(context.Background(), client, server.URL+suffix, sha, path); err == nil {
			t.Fatal("invalid artifact accepted", suffix)
		}
		saved, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(saved, raw) {
			t.Fatal("previous version destroyed", err)
		}
	}
	leftovers, err := filepath.Glob(filepath.Join(directory, ".cities-*"))
	if err != nil || len(leftovers) != 0 {
		t.Fatal("temporary files retained", leftovers, err)
	}
}

func TestFetchRejectsTLS12AndRedirectDowngrade(t *testing.T) {
	raw, sha := archiveFixture(t, "cities500.txt")
	for _, maximum := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		server, client := tlsArchiveServer(t, maximum, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if maximum == tls.VersionTLS13 {
				http.Redirect(w, r, "http://127.0.0.1/not-allowed", http.StatusFound)
				return
			}
			_, _ = w.Write(raw)
		}))
		if err := fetch(context.Background(), client, server.URL, sha, filepath.Join(t.TempDir(), "cities.zip")); err == nil {
			t.Fatal("unsafe transport accepted")
		}
	}
}

func TestFetchCancellationAndInputValidation(t *testing.T) {
	_, sha := archiveFixture(t, "cities500.txt")
	server, client := tlsArchiveServer(t, tls.VersionTLS13, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := fetch(ctx, client, server.URL, sha, filepath.Join(t.TempDir(), "cities.zip")); err == nil {
		t.Fatal("cancelled download succeeded")
	}
	for _, url := range []string{"http://example.test/a", "https://user:secret@example.test/a", "https://example.test/a#fragment"} {
		if err := fetch(context.Background(), client, url, sha, "/unused"); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("unsafe URL or secret in error", err)
		}
	}
	if err := fetch(context.Background(), client, server.URL, sha, "relative.zip"); err == nil {
		t.Fatal("relative output accepted")
	}
}

func TestVerifyArchiveRejectsWrongLayoutAndDigest(t *testing.T) {
	for _, name := range []string{"cities500.txt", "unexpected.txt"} {
		raw, sha := archiveFixture(t, name)
		path := filepath.Join(t.TempDir(), "cities.zip")
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		err := VerifyArchive(context.Background(), path, sha)
		if (err == nil) != (name == "cities500.txt") {
			t.Fatal(name, err)
		}
		if err := VerifyArchive(context.Background(), path, strings.Repeat("0", 64)); err == nil {
			t.Fatal("wrong digest accepted")
		}
	}
}
