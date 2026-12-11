package transport

import (
	"context"
	"net/http"
	"strings"

	auditwire "memoryplanet/contracts/audit"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type AuditQueries interface {
	PrivacyOperation(context.Context, string, string) (map[string]any, error)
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
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:user-command")
			if err != nil {
				return err
			}
			if !upload.ValidID(r.PathValue("id")) {
				return fault.New("invalid_request")
			}
			out, err := s.Audit.PrivacyOperation(r.Context(), claims.Subject, r.PathValue("id"))
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)

	mux.Handle(
		"POST /internal/v1/audit:page",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:user-command")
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
