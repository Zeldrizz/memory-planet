package transport

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Authority interface {
	Exchange(context.Context, string, string, string) (string, error)
	Authorize(context.Context, string, *tls.ConnectionState, string) (delegation.Claims, error)
	Status(context.Context, string) (identity.AccountStatus, error)
}
type Proofs interface {
	Proof(context.Context, string, string) (wire.Proof, error)
}
type Exports interface {
	CreateExport(context.Context, workflow.Command) (workflow.Status, error)
}
type Server struct {
	Audit         AuditQueries
	Imports       ImportCommands
	ImportQueries ImportQueries
	Step          func(context.Context, workflow.Reference) (bool, error)
	Queries       Queries
	Stream        *http.Client
	Streams       chan struct{}
	MediaURL      string
	Deleter       Deleter
	Proofs        Proofs
	Exports       Exports
	Authority     Authority
	Ready         func(context.Context) error
	Logger        *slog.Logger
}

func (s Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.auditRoutes(mux)
	s.importRoutes(mux)
	s.deletionRoutes(mux)
	s.queryRoutes(mux)
	mux.Handle(
		"GET /internal/v1/workflows/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			owner, err := proofOwner(r)
			if err != nil {
				return err
			}
			id := r.PathValue("id")
			if !workflow.ValidID(id) {
				return fault.New("invalid_request")
			}
			proof, err := s.Proofs.Proof(r.Context(), owner, id)
			if err != nil {
				return err
			}
			if proof.ID != id || proof.OwnerID != owner {
				return fault.New("dependency_unavailable")
			}
			return servicehttp.JSON(w, 200, proof)
		}), "memories", "media"),
	)
	mux.Handle(
		"POST /internal/v1/public/api/v1/archives/exports",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "archive:user-command")
			if err != nil {
				return err
			}
			var in struct {
				Format    string `json:"format"`
				Originals bool   `json:"include_originals"`
			}
			if err = decode(w, r, &in); err != nil {
				return err
			}
			if in.Format != "memory-planet" || !in.Originals {
				return fault.New("invalid_request")
			}
			key := r.Header.Get("Idempotency-Key")
			if key == "" || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
				return fault.New("precondition_required")
			}
			raw, _ := json.Marshal(in)
			hash := sha256.Sum256(raw)
			out, err := s.Exports.CreateExport(
				r.Context(),
				workflow.Command{OwnerID: claims.Subject, Key: key, Hash: hash[:]},
			)
			if err != nil {
				return err
			}
			w.Header().Set("Location", "/api/v1/archives/exports/"+out.ID)
			return servicehttp.JSON(w, 202, out)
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
			30*time.Second,
		)
		defer cancel()
		w.Header().Set("X-Request-ID", correlation.From(ctx))
		w.Header().Set("Cache-Control", "no-store")
		if err := fn(w, r.WithContext(ctx)); err != nil {
			s.problem(w, err)
		}
	})
}
