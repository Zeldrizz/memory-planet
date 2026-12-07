package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type StorageUsage interface {
	Read(context.Context, string) (wire.Usage, error)
}

func (s Server) storageRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/public/api/v1/me/storage",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:user-command")
			if err != nil {
				return err
			}
			out, err := s.StorageUsage.Read(r.Context(), claims.Subject)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)
}
