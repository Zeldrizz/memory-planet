package journal

import (
	"errors"
	"log/slog"
	"net/http"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

func (s *Store) Handler(logger *slog.Logger) http.Handler { return Handler(logger, Local{Store: s}) }

// Handler is the producer-facing API. ReplicaHandler is a separate trust
// boundary: producers cannot bypass the coordinator to obtain a one-copy ACK.
func Handler(logger *slog.Logger, backend Backend) http.Handler {
	return handler(logger, backend, false)
}
func ReplicaHandler(logger *slog.Logger, store *Store) http.Handler {
	return handler(logger, Local{Store: store}, true)
}

func handler(logger *slog.Logger, backend Backend, replica bool) http.Handler {
	prefix := "/internal/v1"
	writers := []string{"identity", "memories", "media", "archives"}
	readers := []string{"operator", "identity", "memories", "media", "archives"}
	operators := []string{"operator"}
	if replica {
		prefix = "/replica/v1"
		writers, readers, operators = []string{"privacy-journal"}, []string{"privacy-journal"}, []string{"privacy-journal"}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	if replica {
		mux.Handle("GET "+prefix+"/ready", identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if backend.Ready(r.Context()) != nil {
				http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}), operators...))
	}
	mux.Handle("GET "+prefix+"/manifest", identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		manifest, err := backend.Manifest(r.Context())
		if err != nil {
			logger.Error("journal manifest unavailable", "failure_class", "integrity_or_storage")
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		_ = servicehttp.JSON(w, http.StatusOK, manifest)
	}), operators...))
	mux.Handle("PUT "+prefix+"/events/{id}", identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event wire.Envelope
		peer, err := identitytls.Identity(r.TLS)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusForbidden)
			return
		}
		if servicehttp.Decode(w, r, 2<<20, &event) != nil || event.Validate() != nil ||
			event.SchemaVersion != 2 || event.ID != r.PathValue("id") {
			http.Error(w, "invalid encrypted envelope", http.StatusBadRequest)
			return
		}
		if !replica && event.Producer != peer {
			http.Error(w, "producer mismatch", http.StatusForbidden)
			return
		}
		receipt, err := backend.Append(r.Context(), event)
		if err != nil {
			logger.Error("journal append unavailable", "producer", event.Producer, "failure_class", "conflict_or_storage")
			status := http.StatusServiceUnavailable
			if errors.Is(err, ErrConflict) {
				status = http.StatusConflict
			}
			http.Error(w, "journal unavailable", status)
			return
		}
		// digest covers the exact encrypted envelope; reference remains stable
		// for existing owner receipts. Neither field exposes plaintext targets.
		_ = servicehttp.JSON(w, http.StatusOK, struct {
			Receipt
			Digest string `json:"digest"`
		}{receipt, receipt.Reference})
	}), writers...))
	mux.Handle("GET "+prefix+"/events/{id}", identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := identitytls.Identity(r.TLS)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusForbidden)
			return
		}
		data, event, err := backend.Read(r.Context(), r.PathValue("id"))
		if errors.Is(err, ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			logger.Error("journal read unavailable", "failure_class", "integrity_or_storage")
			http.Error(w, "journal unavailable", http.StatusServiceUnavailable)
			return
		}
		if !replica && peer != "operator" && (event.SchemaVersion != 2 || event.Producer != peer) {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = w.Write(data)
	}), readers...))
	return mux
}
