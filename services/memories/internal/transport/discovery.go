package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/discovery"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ProjectionSource interface {
	ProjectionDelta(context.Context, identity.AccountStatus, wire.DeltaQuery) (wire.DeltaPage, error)
	ProjectionOwners(context.Context, string) (wire.OwnersPage, error)
	ProjectionSnapshot(context.Context, identity.AccountStatus, wire.SnapshotQuery) (wire.SnapshotPage, error)
}

func (s *Server) projectionRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/projection-owners/{id}/delta",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id := r.PathValue("id")
			var q wire.DeltaQuery
			if !wire.ValidID(id) {
				return fault.New("invalid_request")
			}
			if err := decode(w, r, &q); err != nil {
				return err
			}
			status, err := s.Owners.Status(r.Context(), id)
			if err != nil {
				return err
			}
			out, err := s.Projection.ProjectionDelta(r.Context(), status, q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "discovery"),
	)

	mux.Handle(
		"GET /internal/v1/projection-owners",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			after := r.URL.Query().Get("after")
			if after != "" && !wire.ValidID(after) {
				return fault.New("invalid_request")
			}
			out, err := s.Projection.ProjectionOwners(r.Context(), after)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "discovery"),
	)
	mux.Handle(
		"POST /internal/v1/projection-owners/{id}/snapshot",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			id := r.PathValue("id")
			var q wire.SnapshotQuery
			if !wire.ValidID(id) {
				return fault.New("invalid_request")
			}
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.Revision < 0 || (q.After != "" && (!wire.ValidID(q.After) || q.Revision == 0)) {
				return fault.New("invalid_request")
			}
			status, err := s.Owners.Status(r.Context(), id)
			if err != nil {
				return err
			}
			out, err := s.Projection.ProjectionSnapshot(r.Context(), status, q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "discovery"),
	)
}
