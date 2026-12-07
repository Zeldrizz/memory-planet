package transport

import (
	"context"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/attachments"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type AssetInspector interface {
	InspectAsset(context.Context, identity.AccountStatus, wire.Fence) (wire.Inspection, error)
}

func (s Server) inspectionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/asset-inspections/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok {
				return fault.New("authentication_required")
			}
			claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "media:owner-inspection")
			if err != nil {
				return err
			}
			var fence wire.Fence
			if err = decode(w, r, &fence); err != nil {
				return err
			}
			if fence.AssetID != r.PathValue("id") || fence.OwnerID != claims.Subject {
				return fault.New("resource_not_found")
			}
			status, err := s.Authority.Status(r.Context(), claims.Subject)
			if err != nil {
				return err
			}
			out, err := s.Inspector.InspectAsset(r.Context(), status, fence)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "memories"),
	)
}
