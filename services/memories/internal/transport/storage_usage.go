package transport

import (
	"context"
	"net/http"

	identity "memoryplanet/contracts/identity"
	wire "memoryplanet/contracts/storage"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type StorageLifecycle interface {
	TrashPage(context.Context, identity.AccountStatus, wire.TrashQuery) (wire.TrashPage, error)
}

func (s *Server) storageRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/storage-owners/{id}/trash",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id, err := resourceID(r.PathValue("id"))
			if err != nil {
				return err
			}
			var q wire.TrashQuery
			if err = decode(w, r, &q); err != nil {
				return err
			}
			if q.After != "" {
				if _, err = resourceID(q.After); err != nil {
					return err
				}
			}
			if q.Revision < 0 || (q.After != "" && q.Revision == 0) {
				return fault.New("invalid_request")
			}
			status, err := s.Owners.Status(r.Context(), id)
			if err != nil {
				return err
			}
			out, err := s.StorageLifecycle.TrashPage(r.Context(), status, q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "media"),
	)
}
