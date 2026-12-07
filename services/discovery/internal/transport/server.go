// Package transport serves private catalog and projection APIs over mTLS.
package transport

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"memoryplanet/discovery/internal/config"
	"memoryplanet/discovery/internal/geodata"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Catalog interface {
	SearchCities(context.Context, string) ([]geodata.Place, error)
}
type Server struct {
	Projection Projection
	Deleter    Deleter
	Catalog    Catalog
	Config     config.Config
	Ready      func(context.Context) error
	Logger     *slog.Logger
}

func (s Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.projectionRoutes(mux)
	mux.Handle(
		"GET /internal/v1/public/api/v1/map/config",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			return servicehttp.JSON(w, 200, s.Config.MapConfig())
		}), "web-bff"),
	)
	mux.Handle(
		"GET /internal/v1/public/api/v1/map/cities",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			places, err := s.Catalog.SearchCities(r.Context(), r.URL.Query().Get("q"))
			if err != nil {
				return err
			}
			return servicehttp.JSON(
				w,
				200,
				map[string]any{"items": places, "attribution": "GeoNames · CC BY 4.0", "scope": "cities500"},
			)
		}), "web-bff"),
	)
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	mux.Handle("GET /health/ready", s.handle(func(w http.ResponseWriter, r *http.Request) error {
		if err := s.Ready(r.Context()); err != nil {
			return fault.Wrap("dependency_unavailable", err)
		}
		w.WriteHeader(204)
		return nil
	}))
	return mux
}
func (s Server) handle(fn func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(
			correlation.With(r.Context(), r.Header.Get("X-Request-ID")),
			5*time.Second,
		)
		defer cancel()
		w.Header().Set("X-Request-ID", correlation.From(ctx))
		w.Header().Set("Cache-Control", "no-store")
		if err := fn(w, r.WithContext(ctx)); err != nil {
			s.problem(w, err)
		}
	})
}
