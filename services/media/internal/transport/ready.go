package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ReadyAssets interface {
	Read(context.Context, string, wire.ReadyRequest) (wire.ReadyAsset, error)
}

func (s Server) readyAssetRoutes(mux *http.ServeMux) {
	mux.Handle("POST /internal/v1/assets/{id}/ready", identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
		var in wire.ReadyRequest
		if err := decode(w, r, &in); err != nil {
			return err
		}
		out, err := s.ReadyAssets.Read(r.Context(), r.PathValue("id"), in)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, http.StatusOK, out)
	}), "memories"))
}
