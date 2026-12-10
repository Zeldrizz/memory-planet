package publicapi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const actor = "11111111-1111-4111-8111-111111111111"
const other = "22222222-2222-4222-8222-222222222222"

func credentials() Credentials {
	return Credentials{Email: "probe@example.test", Password: "not-logged-password", UserID: actor}
}

func login(w http.ResponseWriter, id string) {
	http.SetCookie(w, &http.Cookie{Name: "__Host-mp_session", Value: "private-session-" + id, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(Session{User: User{ID: id, State: "ACTIVE"}, CSRF: "private-csrf", Expires: time.Now().Add(time.Hour)})
}

func secureServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func roots(servers ...*httptest.Server) *x509.CertPool {
	pool := x509.NewCertPool()
	for _, server := range servers {
		pool.AddCert(server.Certificate())
	}
	return pool
}

func authenticated(t *testing.T, handler http.HandlerFunc) (*Client, *httptest.Server) {
	t.Helper()
	server := secureServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/auth/login" {
			login(w, actor)
			return
		}
		handler(w, r)
	})
	client, err := New(Options{Origin: server.URL, Roots: roots(server), Credentials: credentials()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	return client, server
}

func requireKind(t *testing.T, err error, kind ErrorKind) {
	t.Helper()
	var failure *Error
	if !errors.As(err, &failure) || failure.Kind != kind {
		t.Fatalf("want %s, got %v", kind, err)
	}
}

func TestConfigurationRejectsUnsafeOriginsAndUnboundAccounts(t *testing.T) {
	for _, origin := range []string{"http://example.test", "ftp://127.0.0.1", "https://user:pass@example.test", "https://example.test/api", "https://example.test?token=private", "https://example.test#private", "https://:443"} {
		if client, err := New(Options{Origin: origin, Credentials: credentials()}); err == nil {
			client.Close()
			t.Fatal("unsafe origin accepted", origin)
		}
	}
	for _, id := range []string{"", "ABCD1234-1111-4111-8111-111111111111", other[:12], "00000000-0000-0000-0000-000000000000"} {
		input := credentials()
		input.UserID = id
		if client, err := New(Options{Origin: "https://example.test", Credentials: input}); err == nil {
			client.Close()
			t.Fatal("unbound account accepted")
		}
	}
	if _, err := New(Options{Origin: "https://example.test", Credentials: credentials(), ObjectOrigins: []string{"http://remote.test"}}); err == nil {
		t.Fatal("insecure remote object origin accepted")
	}
}

func TestAuthenticationIsBoundAndRenewalIsSerialized(t *testing.T) {
	var logins atomic.Int32
	server := secureServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/auth/login" {
			t.Error("unexpected request")
			return
		}
		logins.Add(1)
		if r.Header.Get("Origin") != "https://"+r.Host {
			t.Error("login lacks actual public origin")
		}
		login(w, actor)
	})
	client, err := New(Options{Origin: server.URL, Roots: roots(server), Credentials: credentials()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			if err := client.Authenticate(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if logins.Load() != 1 {
		t.Fatal("concurrent checks created a login storm", logins.Load())
	}
}

func TestWrongAccountCannotPublishItsCookies(t *testing.T) {
	var wrong atomic.Bool
	var protected atomic.Int32
	server := secureServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/auth/login" {
			id := actor
			if wrong.Load() {
				id = other
			}
			login(w, id)
			return
		}
		protected.Add(1)
		t.Error("an unbound client reached a protected endpoint")
	})
	client, err := New(Options{Origin: server.URL, Roots: roots(server), Credentials: credentials()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_, err = client.JSON(t.Context(), "POST", "/api/v1/memories", map[string]string{}, nil, Call{})
	requireKind(t, err, NotAuthenticated)
	wrong.Store(true)
	err = client.Authenticate(t.Context())
	requireKind(t, err, WrongAccount)
	_, err = client.JSON(t.Context(), "POST", "/api/v1/memories", map[string]string{}, nil, Call{})
	requireKind(t, err, NotAuthenticated)
	if len(client.http.Jar.Cookies(client.origin)) != 0 || protected.Load() != 0 {
		t.Fatal("unverified login escaped its isolated jar")
	}
}

func TestJSONPreservesPublicProtocolAndMakesNoErrorRetry(t *testing.T) {
	var attempts atomic.Int32
	client, _ := authenticated(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if r.Header.Get("Origin") != "https://"+r.Host || r.Header.Get("X-CSRF-Token") != "private-csrf" ||
			r.Header.Get("Idempotency-Key") != "new-command" || r.Header.Get("If-Match") != `"memory:version"` ||
			!strings.Contains(r.Header.Get("Cookie"), "private-session-") {
			t.Error("public session/CSRF/conditional protocol lost")
		}
		w.WriteHeader(429)
		_, _ = io.WriteString(w, "PRIVATE response must not be logged")
	})
	_, err := client.JSON(t.Context(), "POST", "/api/v1/memories", map[string]string{"title": "PRIVATE"}, nil, Call{Key: "new-command", ETag: `"memory:version"`})
	requireKind(t, err, Status)
	if attempts.Load() != 1 || strings.Contains(err.Error(), "PRIVATE") || strings.Contains(err.Error(), "private-session") {
		t.Fatal("retry or sensitive error diagnostics")
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var destination atomic.Int32
	second := secureServer(t, func(w http.ResponseWriter, r *http.Request) { destination.Add(1) })
	client, _ := authenticated(t, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, second.URL+"/leak", 307) })
	_, err := client.JSON(t.Context(), "GET", "/api/v1/memories", nil, nil, Call{})
	requireKind(t, err, Status)
	if destination.Load() != 0 {
		t.Fatal("followed redirect carrying a session")
	}
}

func TestResponseSizeAndJSONShapeAreBounded(t *testing.T) {
	for _, value := range []string{"not JSON", `{"items":[]} {}`, strings.Repeat(" ", maxJSON+1)} {
		t.Run("invalid response", func(t *testing.T) {
			client, _ := authenticated(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, value)
			})
			var out map[string]any
			_, err := client.JSON(t.Context(), "GET", "/api/v1/memories", nil, &out, Call{})
			requireKind(t, err, InvalidResponse)
		})
	}
}

func TestBodyReadHonorsCancellation(t *testing.T) {
	started := make(chan struct{})
	client, _ := authenticated(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		var out map[string]any
		_, err := client.JSON(ctx, "GET", "/api/v1/memories", nil, &out, Call{})
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("body did not start")
	}
	cancel()
	select {
	case err := <-done:
		requireKind(t, err, Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("canceled read remained running")
	}
}

func TestUntrustedTLSAndTLS12AreRejected(t *testing.T) {
	for _, old := range []bool{false, true} {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { login(w, actor) }))
		if old {
			server.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
		}
		server.StartTLS()
		options := Options{Origin: server.URL, Credentials: credentials()}
		if old {
			options.Roots = roots(server)
		}
		client, err := New(options)
		if err != nil {
			t.Fatal(err)
		}
		err = client.Authenticate(t.Context())
		requireKind(t, err, Unavailable)
		client.Close()
		server.Close()
	}
}

func TestSignedPartCannotLeakCredentialsOrChangeOrigin(t *testing.T) {
	var uploads atomic.Int32
	store := secureServer(t, func(w http.ResponseWriter, r *http.Request) {
		uploads.Add(1)
		if r.Header.Get("Cookie") != "" || r.Header.Get("X-CSRF-Token") != "" || r.Header.Get("Authorization") != "" {
			t.Error("browser credentials leaked to object storage")
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) != "part" || r.ContentLength != 4 || r.Header.Get("X-Amz-Content-Sha256") != "digest" {
			t.Error("signed bytes/headers changed")
		}
		w.Header().Set("ETag", `"part-etag"`)
	})
	app := secureServer(t, func(w http.ResponseWriter, r *http.Request) { login(w, actor) })
	client, err := New(Options{Origin: app.URL, Roots: roots(app, store), ObjectOrigins: []string{store.URL}, Credentials: credentials()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err = client.Authenticate(t.Context()); err != nil {
		t.Fatal(err)
	}
	headers := map[string]string{"Content-Length": "4", "X-Amz-Content-Sha256": "digest"}
	etag, err := client.PutPart(t.Context(), store.URL+"/object?X-Amz-Signature=private", headers, []byte("part"))
	if err != nil || etag != `"part-etag"` || uploads.Load() != 1 {
		t.Fatal("signed upload failed", err)
	}
	for _, target := range []string{app.URL + "/object", store.URL + "/object#fragment", "https://user:pass@untrusted.test/object"} {
		_, err = client.PutPart(t.Context(), target, headers, []byte("part"))
		requireKind(t, err, InvalidRequest)
	}
	for _, bad := range []map[string]string{{"Cookie": "secret"}, {"Authorization": "secret"}, {"Content-Length": "5"}, {"Host": "elsewhere.test"}, {"Connection": "keep-alive"}} {
		_, err = client.PutPart(t.Context(), store.URL+"/object", bad, []byte("part"))
		requireKind(t, err, InvalidRequest)
	}
	if uploads.Load() != 1 {
		t.Fatal("an unsafe signed target/header reached the network")
	}
}
