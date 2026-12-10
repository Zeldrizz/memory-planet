package transport

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	auditwire "memoryplanet/contracts/audit"
	"memoryplanet/platform/securetoken"
	"memoryplanet/web-bff/internal/config"
	"memoryplanet/web-bff/internal/upstream"
)

const actorID = "11111111-1111-4111-8111-111111111111"

func facade(t *testing.T, handler func(string, http.ResponseWriter, *http.Request)) *Server {
	t.Helper()
	s := &Server{
		Config: config.Config{
			PublicOrigin: "http://app.test",
			CookieName:   "mp_session",
			WebDir:       t.TempDir(),
			Cursor: securetoken.Keyring{
				Current: "test",
				Keys:    map[string][]byte{"test": bytes.Repeat([]byte{17}, 32)},
			},
		},
		Clients: map[string]upstream.Client{},
		Streams: make(chan struct{}, 2),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, owner := range []string{"identity", "memories", "media", "discovery", "archives"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if owner == "identity" && r.URL.Path == "/internal/v1/auth/session" {
				if r.Header.Get("Authorization") != "Session browser-secret" {
					http.Error(w, `{"code":"authentication_required"}`, 401)
					return
				}
				_ = json.NewEncoder(w).
					Encode(Session{User: User{ID: actorID, Version: 7, IsAdmin: true, State: "ACTIVE"}, CSRF: "csrf-test", ID: actorID, AuthVersion: 9})
				return
			}
			if owner == "identity" && r.URL.Path == "/internal/v1/delegations" {
				var input struct{ Audience, Scope string }
				_ = json.NewDecoder(r.Body).Decode(&input)
				_ = json.NewEncoder(w).Encode(delegationResult{Token: input.Audience + "-proof", Session: Session{User: User{ID: actorID, Version: 7, IsAdmin: true, State: "ACTIVE"}, CSRF: "csrf-test", ID: actorID, AuthVersion: 9, ExpiresAt: time.Now().Add(time.Hour)}})
				return
			}
			handler(owner, w, r)
		}))
		t.Cleanup(server.Close)
		s.Clients[owner] = upstream.Client{HTTP: server.Client(), Endpoint: server.URL}
	}
	return s
}

func request(
	t *testing.T,
	s *Server,
	method, path, body string,
	headers http.Header,
) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, "http://app.test"+path, strings.NewReader(body))
	r.RemoteAddr = "192.0.2.5:4567"
	r.Header.Set("Origin", s.Config.PublicOrigin)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-CSRF-Token", "csrf-test")
	r.AddCookie(&http.Cookie{Name: s.Config.CookieName, Value: "browser-secret"})
	for name, values := range headers {
		r.Header[name] = values
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}
func requireStatus(t *testing.T, w *httptest.ResponseRecorder, status int) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status=%d want=%d response=%s", w.Code, status, w.Body.String())
	}
}
func TestExactPublicRouteInventory(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("../../../..", "api/openapi.json"))
	if err != nil {
		t.Fatal(err)
	}
	var source struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if json.Unmarshal(raw, &source) != nil {
		t.Fatal("OpenAPI")
	}
	got := map[string]bool{}
	for _, route := range Routes() {
		key := route.Method + " " + route.Path
		if got[key] {
			t.Fatal("duplicate", key)
		}
		got[key] = true
	}
	count := 0
	for path, operations := range source.Paths {
		for method := range operations {
			switch method {
			case "get", "post", "put", "delete", "patch", "head":
				count++
				key := strings.ToUpper(method) + " " + path
				if !got[key] {
					t.Fatal("missing", key)
				}
			}
		}
	}
	if count == 0 || len(got) != count {
		t.Fatal("route count", len(got), count)
	}
}
func TestAuthenticationCSRFAndBoundedBody(t *testing.T) {
	s := facade(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		t.Error("unexpected owner call")
		w.WriteHeader(500)
	})
	cases := []struct {
		name, method, path, body string
		headers                  http.Header
		status                   int
	}{
		{"missing session", "GET", "/api/v1/memories", "", http.Header{"Cookie": nil}, 401},
		{
			"wrong origin",
			"POST",
			"/api/v1/memories",
			"{}",
			http.Header{"Origin": []string{"https://evil.test"}},
			403,
		},
		{"missing csrf", "POST", "/api/v1/memories", "{}", http.Header{"X-Csrf-Token": nil}, 403},
		{
			"wrong media type",
			"POST",
			"/api/v1/memories",
			"{}",
			http.Header{"Content-Type": []string{"text/plain"}},
			415,
		},
		{"oversize", "POST", "/api/v1/memories", `{"title":"` + strings.Repeat("a", 1<<20) + `"}`, nil, 413},
		{"multiple JSON", "POST", "/api/v1/memories", "{}{}", nil, 400},
		{"unknown route", "GET", "/api/v1/not-a-route", "", nil, 404},
		{"internal route", "POST", "/internal/v1/admin/commands", "{}", nil, 405},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := request(t, s, c.method, c.path, c.body, c.headers)
			requireStatus(t, w, c.status)
		})
	}
}
func TestProxyHeaderIsolationAndPublicError(t *testing.T) {
	s := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
		if owner != "memories" || r.URL.Path != "/internal/v1/public/api/v1/memories/"+actorID {
			t.Error("wrong target")
		}
		if r.Header.Get("Authorization") != "Bearer memories-proof" || r.Header.Get("Cookie") != "" ||
			r.Header.Get("X-Owner-ID") != "" ||
			r.Header.Get("X-Forwarded-For") != "" {
			t.Error("identity header leak")
		}
		if r.Header.Get("X-Client-IP") != "192.0.2.5" || r.Header.Get("Idempotency-Key") != "retry-1" ||
			r.Header.Get("If-Match") != `"memory:`+actorID+`:1"` {
			t.Error("lost public binding")
		}
		w.WriteHeader(412)
		_, _ = w.Write([]byte(`{"code":"version_conflict","secret":"private-owner-detail"}`))
	})
	w := request(t, s, "PATCH", "/api/v1/memories/"+actorID, `{"title":"new"}`, http.Header{
		"Authorization": []string{
			"Bearer browser-forgery",
		},
		"X-Owner-Id":      []string{"forged"},
		"X-Client-Ip":     []string{"forged"},
		"X-Forwarded-For": []string{"198.51.100.9"},
		"Idempotency-Key": []string{"retry-1"},
		"If-Match":        []string{`"memory:` + actorID + `:1"`},
	})
	requireStatus(t, w, 412)
	if strings.Contains(w.Body.String(), "private-owner") ||
		!strings.Contains(w.Body.String(), "urn:memory-planet:problem:version_conflict") ||
		w.Header().Get("X-Request-ID") == "" {
		t.Fatal("unsafe/missing problem envelope")
	}
}
func TestLoginTokenOnlyInCookie(t *testing.T) {
	s := facade(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).
			Encode(map[string]any{"user": User{ID: actorID}, "csrf_token": "new-csrf", "token": "new-session-secret", "expires_at": time.Now().Add(time.Hour), "auth_version": 99})
	})
	w := request(
		t,
		s,
		"POST",
		"/api/v1/auth/login",
		`{"email":"user@example.test","password":"example-only"}`,
		nil,
	)
	requireStatus(t, w, 200)
	if strings.Contains(w.Body.String(), "new-session-secret") ||
		strings.Contains(w.Body.String(), "auth_version") {
		t.Fatal("internal session data leaked")
	}
	cookies := w.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatal("cookie attributes")
	}
}
func TestAuditGlobalPaginationCutoffAndFailure(t *testing.T) {
	cutoff := time.Now().Add(-time.Hour).UTC()
	all := map[string][]auditwire.Item{}
	for i, owner := range auditOwners {
		for j := 0; j < 31; j++ {
			all[owner] = append(
				all[owner],
				auditwire.Item{
					ID:         uuid.NewString(),
					CreatedAt:  cutoff.Add(-time.Duration(j*4+i) * time.Second),
					Action:     "updated",
					EntityType: "test",
					EntityID:   actorID,
				},
			)
		}
	}
	unavailable := ""
	s := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
		if owner == unavailable {
			w.WriteHeader(503)
			_, _ = w.Write([]byte(`{"code":"dependency_unavailable"}`))
			return
		}
		var window auditwire.Window
		_ = json.NewDecoder(r.Body).Decode(&window)
		page := auditwire.Page{Items: []auditwire.Item{}}
		for _, item := range all[owner] {
			if item.CreatedAt.Before(window.CreatedAt) ||
				(item.CreatedAt.Equal(window.CreatedAt) && item.ID < window.ID) {
				page.Items = append(page.Items, item)
			}
		}
		_ = json.NewEncoder(w).Encode(page)
	})
	seen := map[string]bool{}
	cursor := ""
	last := time.Now()
	for i := 0; i < 3; i++ {
		w := request(t, s, "GET", "/api/v1/me/audit-events?cursor="+cursor, "", nil)
		requireStatus(t, w, 200)
		var page struct {
			Items []auditwire.Item `json:"items"`
			Next  string           `json:"next_cursor"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &page)
		for _, item := range page.Items {
			if seen[item.ID] || item.CreatedAt.After(last) {
				t.Fatal("duplicate/unstable ordering")
			}
			seen[item.ID] = true
			last = item.CreatedAt
		}
		cursor = page.Next
	}
	if len(seen) != 124 || cursor != "" {
		t.Fatal("lost audit records", len(seen))
	}
	unavailable = "media"
	requireStatus(t, request(t, s, "GET", "/api/v1/me/audit-events", "", nil), 503)
}
func TestContentRangeStreaming(t *testing.T) {
	s := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
		if owner != "media" || r.Header.Get("Range") != "bytes=2-4" {
			t.Error("range forwarding")
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Range", "bytes 2-4/10")
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Length", "3")
		w.WriteHeader(206)
		if r.Method != "HEAD" {
			_, _ = w.Write([]byte("234"))
		}
	})
	for _, method := range []string{"GET", "HEAD"} {
		w := request(
			t,
			s,
			method,
			"/api/v1/media/"+actorID+"/original",
			"",
			http.Header{"Range": []string{"bytes=2-4"}},
		)
		if method == http.MethodHead {
			requireStatus(t, w, http.StatusOK)
			if w.Header().Get("Content-Range") != "" || w.Header().Get("Content-Length") != "10" || w.Body.Len() != 0 {
				t.Fatal("HEAD must preserve complete representation metadata without a body")
			}
			continue
		}
		requireStatus(t, w, 206)
		if w.Header().Get("Content-Range") != "bytes 2-4/10" {
			t.Fatal("missing range")
		}
		if method == "GET" && w.Body.String() != "234" {
			t.Fatal("stream corrupted")
		}
	}
}
func TestProxyIPRequiresTrustedImmediatePeer(t *testing.T) {
	s := &Server{Config: config.Config{TrustedProxies: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}}}
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Forwarded-For", "198.51.100.2, 10.1.0.1")
	r.RemoteAddr = "192.0.2.1:80"
	if s.remoteIP(r) != "192.0.2.1" {
		t.Fatal("untrusted forwarding")
	}
	r.RemoteAddr = "10.0.0.1:80"
	if s.remoteIP(r) != "198.51.100.2" {
		t.Fatal("trusted chain")
	}
}

func TestClusterPreviewUsesAuthenticatedMemoriesRoute(t *testing.T) {
	calls := 0
	s := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
		calls++
		if owner != "memories" || r.URL.Path != "/internal/v1/public/api/v1/map/clusters/previews" || r.Method != "POST" {
			t.Fatal("incorrect preview owner or path", owner, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer memories-proof" || r.Header.Get("Cookie") != "" {
			t.Fatal("preview delegation leaked browser credentials")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	})
	requireStatus(t, request(t, s, "POST", "/api/v1/map/clusters/previews", `{"cluster_token":"signed","limit":16}`, nil), 200)
	requireStatus(t, request(t, s, "POST", "/api/v1/map/clusters/previews", `{"cluster_token":"signed"}`, http.Header{"Cookie": nil}), 401)
	requireStatus(t, request(t, s, "POST", "/api/v1/map/clusters/previews", `{"cluster_token":"signed"}`, http.Header{"X-Csrf-Token": nil}), 403)
	if calls != 1 {
		t.Fatal("unauthenticated preview reached owner", calls)
	}
}
