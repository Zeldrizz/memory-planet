package journal

import (
	"errors"
	"log/slog"
	"net/http"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

func (s *Store) Handler(logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(
		"GET /health/live",
		func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) },
	)
	mux.Handle(
		"GET /internal/v1/manifest",
		identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			manifest, err := s.Manifest()
			if err != nil {
				logger.Error("journal manifest unavailable", "failure_class", "integrity_or_storage")
				http.Error(w, "journal unavailable", 503)
				return
			}
			_ = servicehttp.JSON(w, 200, manifest)
		}), "operator"),
	)
	mux.Handle(
		"PUT /internal/v1/events/{id}",
		identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var event wire.Envelope
			peer, err := identitytls.Identity(r.TLS)
			if err != nil {
				http.Error(w, "unauthorized", 403)
				return
			}
			if servicehttp.Decode(w, r, 2<<20, &event) != nil || event.Validate() != nil ||
				event.SchemaVersion != 2 ||
				event.ID != r.PathValue("id") {
				http.Error(w, "invalid encrypted envelope", 400)
				return
			}
			if event.Producer != peer {
				http.Error(w, "producer mismatch", 403)
				return
			}
			receipt, err := s.Append(event)
			if err != nil {
				logger.Error(
					"journal append unavailable",
					"producer",
					peer,
					"failure_class",
					"conflict_or_storage",
				)
				http.Error(w, "journal unavailable", 503)
				return
			}
			_ = servicehttp.JSON(w, 200, receipt)
		}), "identity", "memories", "media", "archives"),
	)
	mux.Handle(
		"GET /internal/v1/events/{id}",
		identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			peer, err := identitytls.Identity(r.TLS)
			if err != nil {
				http.Error(w, "unauthorized", 403)
				return
			}
			data, event, err := s.Read(r.PathValue("id"))
			if errors.Is(err, ErrNotFound) {
				http.NotFound(w, r)
				return
			}
			if err != nil {
				logger.Error("journal read unavailable", "failure_class", "integrity_or_storage")
				http.Error(w, "journal unavailable", 503)
				return
			}
			if peer != "operator" && (event.SchemaVersion != 2 || event.Producer != peer) {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			_, _ = w.Write(data)
		}), "operator", "identity", "memories", "media", "archives"),
	)
	return mux
}
