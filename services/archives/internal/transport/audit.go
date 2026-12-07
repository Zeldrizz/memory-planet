package transport

import (
	"context"
	"net/http"
	"strings"

	"github.com/google/uuid"

	auditwire "memoryplanet/contracts/audit"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type AuditQueries interface {
	AuditWindow(context.Context, string, auditwire.Window) (auditwire.Page, error)
}

func (s *Server) auditRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/public/api/v1/operations/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			if _, err := s.Authority.Authorize(
				r.Context(),
				token,
				r.TLS,
				"archive:user-command",
			); err != nil {
				return err
			}
			if _, err := uuid.Parse(r.PathValue("id")); err != nil {
				return fault.New("invalid_request")
			}
			if err := s.Ready(r.Context()); err != nil {
				return fault.Wrap("dependency_unavailable", err)
			}
			// Archive cancellation/expiry closes workflows, but does not issue an opaque
			// privacy-operation ID. Never reinterpret workflow UUIDs as privacy receipts.
			// Restrictive imported content commands are issued and queried by Memories;
			// physical economy operations by Media; account deletion by Identity.
			return fault.New("resource_not_found")
		}), "web-bff"),
	)

	mux.Handle(
		"POST /internal/v1/audit:page",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "archive:user-command")
			if err != nil {
				return err
			}
			var window auditwire.Window
			if err = decode(w, r, &window); err != nil {
				return err
			}
			if !window.Valid() {
				return fault.New("invalid_request")
			}
			out, err := s.Audit.AuditWindow(r.Context(), claims.Subject, window)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)
}
