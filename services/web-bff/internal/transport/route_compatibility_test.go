package transport

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

func concreteRoute(path string) string {
	return regexp.MustCompile(`\{[^}]+\}`).ReplaceAllString(path, actorID)
}

// Every public operation must retain its authentication boundary, including byte
// routes and composition. A missing route must not masquerade as a SPA response.
func TestAll111RoutesRetainAuthenticationBoundary(t *testing.T) {
	for _, route := range Routes() {
		t.Run(route.Method+" "+route.Path, func(t *testing.T) {
			called := false
			s := facade(t, func(_ string, w http.ResponseWriter, _ *http.Request) {
				called = true
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(400)
				_, _ = io.WriteString(w, `{"code":"invalid_request"}`)
			})
			r := httptest.NewRequest(
				route.Method,
				"http://app.test"+concreteRoute(route.Path),
				strings.NewReader("{}"),
			)
			r.Header.Set("Origin", "http://app.test")
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, r)
			expected := 401
			if route.Public {
				expected = 400
			}
			// Anonymous logout is intentionally idempotent in the baseline API.
			if route.Path == "/api/v1/auth/logout" {
				expected = 204
			}
			requireStatus(t, w, expected)
			if !route.Public && called {
				t.Fatal("unauthenticated request reached an owner")
			}
			if w.Header().Get("X-Request-ID") == "" {
				t.Fatal("missing correlation")
			}
		})
	}
}

// Independent owner extraction must not reserialize ordinary public DTOs or
// silently discard conditional headers/body/query parameters at the BFF.
func TestOwnerFacadePreservesOpaquePublicContract(t *testing.T) {
	for _, route := range Routes() {
		if route.Owner == "identity" || strings.HasPrefix(route.Path, "/api/v1/admin/") ||
			route.Path == "/api/v1/me/audit-events" || route.Path == "/api/v1/operations/{id}" {
			continue // Explicit composition/cookie tests cover these transformations.
		}
		t.Run(route.Method+" "+route.Path, func(t *testing.T) {
			path := concreteRoute(route.Path)
			body := `{"title":"Русский текст","optional":null,"version":9007199254740993}`
			forwarded := false
			s := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/internal/v1/limits/city-search" {
					w.WriteHeader(204)
					return
				}
				forwarded = true
				if owner != route.Owner || r.Method != route.Method ||
					r.URL.Path != "/internal/v1/public"+path ||
					r.URL.RawQuery != "limit=17" {
					t.Error("public route or owner changed")
				}
				for _, name := range []string{"If-Match", "Idempotency-Key"} {
					if r.Header.Get(name) == "" {
						t.Error("precondition lost", name)
					}
				}
				if route.Body {
					got, _ := io.ReadAll(r.Body)
					if string(got) != body {
						t.Error("request DTO altered")
					}
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("ETag", `"memory:example:7"`)
				if route.Method != "HEAD" {
					_, _ = io.WriteString(w, body)
				}
			})
			w := request(t, s, route.Method, path+"?limit=17", body, http.Header{
				"If-Match": {`"memory:example:6"`}, "Idempotency-Key": {"contract-check"},
			})
			requireStatus(t, w, 200)
			if !forwarded {
				t.Fatal("owner was bypassed")
			}
			if route.Method != "HEAD" && w.Body.String() != body {
				t.Fatal("response DTO altered")
			}
			if w.Header().Get("ETag") != `"memory:example:7"` {
				t.Fatal("resource version lost")
			}
		})
	}
}
