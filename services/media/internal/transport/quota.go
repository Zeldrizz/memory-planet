package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type QuotaCommands interface {
	Apply(context.Context, wire.CommandReference) (wire.QuotaSubmission, error)
}
type QuotaQueries interface {
	Quotas(context.Context, []string) ([]wire.Quota, error)
	StoragePolicy(context.Context) (wire.Policy, error)
}

func (s Server) adminRead(r *http.Request) error {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:account-admin-read")
	if err != nil {
		return err
	}
	status, err := s.Authority.Status(r.Context(), claims.Subject)
	if err != nil {
		return err
	}
	if !upload.Active(status, claims.Subject) || !status.IsAdmin {
		return fault.New("operation_not_allowed")
	}
	return nil
}
func (s Server) quotaRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/admin/quota-commands",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var ref wire.CommandReference
			if err := decode(w, r, &ref); err != nil {
				return err
			}
			out, err := s.QuotaCommands.Apply(r.Context(), ref)
			if err != nil {
				return err
			}
			if !out.ValidFor(ref) {
				return fault.New("dependency_unavailable")
			}
			status := http.StatusOK
			if out.State == "ACCEPTED" {
				status = http.StatusAccepted
			}
			return servicehttp.JSON(w, status, out)
		}), "web-bff", "identity"),
	)
	mux.Handle(
		"POST /internal/v1/quotas:batch",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			if err := s.adminRead(r); err != nil {
				return err
			}
			var input struct {
				IDs []string `json:"ids"`
			}
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if len(input.IDs) < 1 || len(input.IDs) > 50 {
				return fault.New("invalid_request")
			}
			for _, id := range input.IDs {
				if !upload.ValidID(id) {
					return fault.New("invalid_request")
				}
			}
			out, err := s.QuotaQueries.Quotas(r.Context(), input.IDs)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, map[string]any{"items": out})
		}), "web-bff"),
	)
	mux.Handle(
		"GET /internal/v1/admin/storage-policy",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			if err := s.adminRead(r); err != nil {
				return err
			}
			out, err := s.QuotaQueries.StoragePolicy(r.Context())
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)
}
