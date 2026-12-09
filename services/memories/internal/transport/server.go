// Package transport retains the public memory/social/library representations on
// a private mTLS endpoint. Web BFF owns public cookies and CSRF enforcement.
package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/mapread"
	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/observability"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/delegation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type Authority interface {
	access.Directory
	Authorize(context.Context, string, *tls.ConnectionState, string) (delegation.Claims, error)
	LookupHandle(context.Context, string) (wire.ProfileCard, error)
}
type Provisioner interface {
	Apply(context.Context, wire.ProvisionCommand) error
}
type LookupLimiter interface {
	LimitLookup(context.Context, string) error
}

// RequestScope fixes physical selection before a repository is constructed.
// Identity facts authorize the actor; Owner is only an untrusted routing hint.
type RequestScope struct {
	Snapshot   access.Snapshot
	Owner      string
	Candidates []string
}

// RequestBoundary creates a repository; each adapter owns its SQL roots.
type RequestBoundary func(context.Context, RequestScope, func(Repository) error) error

type Keys struct {
	Cursor  securetoken.Keyring `json:"cursor"`
	Journal securetoken.Keyring `json:"journal"`
}
type Principal struct {
	Actor, Target, Owner string
	Repository           Repository
}
type Server struct {
	Creations          CreationObserver
	Audit              AuditQueries
	Imports            ImportCommands
	Exports            ExportSnapshots
	Map                mapread.Service
	Projection         ProjectionSource
	StorageLifecycle   StorageLifecycle
	EconomyRecords     EconomyRecords
	EconomyCoordinator EconomyCoordinatorFactory
	Delegations        DelegationExchange
	CancelledUploads   CancelledUploads
	MediaRPC           servicehttp.RPC
	MaxFileBytes       int64
	UploadProofs       UploadPreparer
	UploadCoordinator  UploadCoordinatorFactory
	UploadReader       UploadReader
	Actions            AttachmentActions
	Deleter            Deleter
	Physical           PhysicalResults
	Owners             OwnerAuthority
	Authority          Authority
	Access             access.Service
	Within             RequestBoundary
	Provisioner        Provisioner
	Limiter            LookupLimiter
	Ready              func(context.Context) error
	Keys               Keys
	Logger             *slog.Logger
	mux                *http.ServeMux
}

func (s *Server) Handler() http.Handler {
	s.mux = http.NewServeMux()
	s.memoryRoutes()
	s.libraryRoutes()
	s.socialRoutes()
	s.mediaCommandRoutes()
	s.mediaInspectionRoutes()
	s.mediaMetadataRoutes()
	internal := http.NewServeMux()
	s.auditRoutes(internal)
	s.exportSnapshotRoutes(internal)
	s.projectionRoutes(internal)
	s.storageRoutes(internal)
	s.economyRoutes(internal)
	s.attachmentRoutes(internal)
	s.attachmentActionRoutes(internal)
	s.deletionRoutes(internal)
	s.uploadRoutes(internal)
	s.cancellationRoutes(internal)
	internal.Handle(
		"/internal/v1/public/",
		identitytls.Permit(http.StripPrefix("/internal/v1/public", s.mux), "web-bff"),
	)
	internal.Handle(
		"PUT /internal/v1/accounts/{id}/provision",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var command wire.ProvisionCommand
			if err := decode(w, r, &command); err != nil {
				return err
			}
			if command.OwnerID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			if err := s.Provisioner.Apply(r.Context(), command); err != nil {
				return err
			}
			w.WriteHeader(http.StatusNoContent)
			return nil
		}), "identity"),
	)
	internal.HandleFunc(
		"GET /health/live",
		func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) },
	)
	internal.Handle("GET /health/ready", s.handle(func(w http.ResponseWriter, r *http.Request) error {
		if err := s.Ready(r.Context()); err != nil {
			return fault.Wrap("dependency_unavailable", err)
		}
		w.WriteHeader(204)
		return nil
	}))
	return internal
}
func (s *Server) route(pattern string, next http.Handler) { s.mux.Handle(pattern, next) }
func (s *Server) handle(next func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := correlation.With(r.Context(), r.Header.Get("X-Request-ID"))
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		w.Header().Set("X-Request-ID", correlation.From(ctx))
		w.Header().Set("Cache-Control", "no-store")
		if err := next(w, r.WithContext(ctx)); err != nil {
			s.problem(w, err)
		}
	})
}
func (s *Server) authenticated(next func(http.ResponseWriter, *http.Request, Principal) error) http.Handler {
	return s.handle(func(w http.ResponseWriter, r *http.Request) error {
		const prefix = "Bearer "
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, prefix) {
			return fault.New("authentication_required")
		}
		claims, err := s.Authority.Authorize(
			r.Context(),
			strings.TrimPrefix(auth, prefix),
			r.TLS,
			"memory:user-command",
		)
		if err != nil {
			return err
		}
		principal := Principal{Actor: claims.Subject}
		extra, err := s.prepareTarget(w, r, &principal)
		if err != nil {
			return err
		}
		scope, err := s.requestScope(w, r, principal.Actor, extra)
		if err != nil {
			return err
		}
		response := &bufferedResponse{header: make(http.Header)}
		principal.Owner = scope.Owner
		err = s.Within(r.Context(), scope, func(repo Repository) error {
			principal.Repository = repo
			if err := next(response, r, principal); err != nil {
				return err
			}
			return response.err
		})
		if err != nil {
			return err
		}
		if s.Creations != nil && response.created != "" {
			s.Creations.Created(response.created)
		}
		// No bytes escape until the repository boundary has completed successfully.
		for name, values := range response.header {
			w.Header()[name] = values
		}
		status := response.status
		if status == 0 {
			status = 200
		}
		w.WriteHeader(status)
		_, err = w.Write(response.body.Bytes())
		return err
	})
}

// Resolve handles before the SQL transaction; only Identity owns uniqueness.
// Keep the exact request body so the legacy idempotency hash remains unchanged.
func (s *Server) prepareTarget(w http.ResponseWriter, r *http.Request, p *Principal) ([]string, error) {
	extra := []string{}
	handle := r.PathValue("handle")
	if r.Method == http.MethodPost && r.URL.Path == "/api/v1/friend-requests" {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			return nil, fault.New("payload_too_large")
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var input struct {
			Handle string `json:"target_handle"`
		}
		if err = json.Unmarshal(raw, &input); err != nil {
			return nil, fault.New("invalid_request")
		}
		handle = input.Handle
	}
	if handle != "" {
		handle = strings.ToLower(strings.TrimSpace(handle))
		if !memory.ValidHandle(handle) {
			if r.Method == http.MethodPost {
				return nil, fault.New("invalid_request")
			}
			return nil, fault.New("resource_not_found")
		}
		if r.Method == http.MethodGet {
			if err := s.Limiter.LimitLookup(r.Context(), p.Actor); err != nil {
				return nil, err
			}
		}
		profile, err := s.Authority.LookupHandle(r.Context(), handle)
		if err != nil {
			return nil, err
		}
		p.Target = profile.ID
		extra = append(extra, profile.ID)
	}
	for _, name := range []string{"user_id", "viewer"} {
		if id := r.PathValue(name); id != "" {
			extra = append(extra, id)
		}
	}
	if strings.HasPrefix(r.URL.Path, "/api/v1/me/blocks/") ||
		strings.HasPrefix(r.URL.Path, "/api/v1/friends/") {
		extra = append(extra, r.PathValue("id"))
	}
	return extra, nil
}

type bufferedResponse struct {
	created observability.Resource
	header  http.Header
	body    bytes.Buffer
	status  int
	err     error
}

func (b *bufferedResponse) Header() http.Header { return b.header }
func (b *bufferedResponse) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}
func (b *bufferedResponse) Write(raw []byte) (int, error) {
	if b.body.Len()+len(raw) > 32<<20 {
		b.err = fault.New("dependency_unavailable")
		return 0, b.err
	}
	if b.status == 0 {
		b.status = 200
	}
	return b.body.Write(raw)
}
