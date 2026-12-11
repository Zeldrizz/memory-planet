// Package transport preserves the browser contract while calling independent owners.
package transport

import (
	"context"
	_ "embed"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/telemetry"
	"memoryplanet/web-bff/internal/config"
	"memoryplanet/web-bff/internal/upstream"
)

type Route struct {
	Method, Path, Owner  string
	Public, Body, Stream bool
}

//go:embed routes.json
var routeData []byte

func Routes() []Route {
	var routes []Route
	if err := json.Unmarshal(routeData, &routes); err != nil {
		panic("invalid compiled public routes")
	}
	return routes
}

type Server struct {
	Release  string
	Instance string
	Metrics  prometheus.Registerer
	Config   config.Config
	Clients  map[string]upstream.Client
	Logger   *slog.Logger
	Streams  chan struct{}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	metrics := newMetrics()
	demo := sliDemo{config: s.Config.SLIDemo}
	if s.Metrics != nil {
		s.Metrics.MustRegister(metrics.requests, metrics.duration, metrics.streams)
	}

	mux.HandleFunc("GET /metrics", http.NotFound)
	for _, route := range Routes() {
		mux.HandleFunc(route.Method+" "+route.Path, func(w http.ResponseWriter, r *http.Request) {
			budget := 10 * time.Second
			if route.Stream {
				budget = 30 * time.Minute
			}
			ctx, cancel := context.WithTimeout(r.Context(), budget)
			defer cancel()
			r = r.WithContext(ctx)
			if err := demo.apply(r, route); err != nil {
				s.problem(w, err)
				return
			}
			if err := s.execute(w, r, route, func(outcome string) {
				metrics.streams.WithLabelValues(r.Pattern, outcome).Inc()
			}); err != nil {
				s.problem(w, err)
			}
		})
	}
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	// BFF owns no persistent state. Owner readiness is checked by each owner, so an
	// unavailable archive worker does not remove the entire public facade.
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /", s.static)

	dispatch := metrics.wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api := strings.HasPrefix(r.URL.Path, "/api/")
		_, pattern := mux.Handler(r)
		unmatchedAPI := api && (pattern == "" || pattern == "GET /")
		if unmatchedAPI {
			r.Pattern = ""
		} else {
			r.Pattern = pattern
		}

		if r.Method == http.MethodOptions {
			s.problem(w, fault.New("operation_not_allowed"))
			return
		}

		if unsafe(r.Method) && r.Header.Get("Origin") != s.Config.PublicOrigin {
			s.problem(w, fault.New("csrf_failed"))
			return
		}

		if unmatchedAPI {
			s.problem(w, fault.New("resource_not_found"))
			return
		}

		// ServeMux sets PathValue when it dispatches a matched request.
		mux.ServeHTTP(w, r)
	}))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := correlation.With(r.Context(), uuid.NewString())
		ctx, _ = telemetry.Start(ctx, "")
		r = r.WithContext(ctx)

		if s.Release != "" {
			w.Header().Set("X-Memory-Planet-Version", s.Release)
			if s.Instance != "" {
				w.Header().Set("X-Memory-Planet-Pod", s.Instance)
			}
		}
		w.Header().Set("X-Request-ID", correlation.From(ctx))
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Permissions-Policy", "geolocation=(self), camera=(self), microphone=(self)")
		if s.Config.SecureCookies {
			w.Header().Set("Strict-Transport-Security", "max-age=31536000")
		}

		api := strings.HasPrefix(r.URL.Path, "/api/")
		if api {
			w.Header().Set("Cache-Control", "private, no-store")
		}

		dispatch.ServeHTTP(w, r)
	})
}

func unsafe(method string) bool {
	return method != http.MethodGet && method != http.MethodHead && method != http.MethodOptions
}

func (s *Server) execute(w http.ResponseWriter, r *http.Request, route Route, observeStream func(string)) error {
	var session Session
	var authorization string
	var err error
	if !route.Public {
		if route.Path == "/api/v1/operations/{id}" {
			if s.sessionAuthorization(r) == "" {
				return fault.New("authentication_required")
			}
			route.Owner, err = operationOwner(r, s.Config.AllowOwnerlessOperationLookup)
			if err != nil {
				return err
			}
			if route.Owner == "" {
				return s.ownerlessOperation(w, r)
			}
		}
		if delegationScope(route.Owner) != "" && !strings.HasPrefix(route.Path, "/api/v1/admin/") {
			session, authorization, err = s.authorize(r, route.Owner)
		} else {
			session, err = s.session(r)
		}
		if err != nil {
			return err
		}
		if unsafe(r.Method) && !equalCSRF(session.CSRF, r.Header.Get("X-CSRF-Token")) {
			return fault.New("csrf_failed")
		}
	}
	if strings.HasPrefix(route.Path, "/api/v1/admin/") {
		return s.admin(w, r, session)
	}
	switch route.Path {
	case "/api/v1/me/audit-events":
		return s.auditPage(w, r, session)
	case "/api/v1/operations/{id}":
		return s.operation(w, r, route.Owner, authorization)
	}
	if route.Owner == "identity" {
		return s.account(w, r, session, route)
	}
	if route.Path == "/api/v1/map/cities" {
		_, err = s.Clients["identity"].Request(
			r.Context(),
			"POST",
			"/internal/v1/limits/city-search",
			"",
			nil,
			s.headers(r),
		)
		if err != nil {
			return err
		}
	}
	path := "/internal/v1/public" + r.URL.EscapedPath()
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	if route.Stream {
		return s.stream(w, r, route.Owner, path, authorization, observeStream)
	}
	var body []byte
	if route.Body {
		body, err = readJSON(w, r)
		if err != nil {
			return err
		}
	}
	out, err := s.Clients[route.Owner].Request(r.Context(), r.Method, path, authorization, body, s.headers(r))
	if err != nil {
		return err
	}
	return send(w, out)
}
