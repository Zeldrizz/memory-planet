package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ExportSnapshots interface {
	Create(context.Context, wire.Workflow) (wire.Snapshot, error)
	Page(context.Context, wire.SnapshotQuery) (wire.SnapshotPage, error)
	Inclusion(context.Context, wire.InclusionQuery) (wire.Inclusion, error)
	Close(context.Context, wire.Workflow) (wire.CloseReceipt, error)
}

func (s *Server) exportSnapshotRoutes(mux *http.ServeMux) {
	s.importRoutes(mux)
	mux.Handle(
		"POST /internal/v1/export-snapshots/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in wire.Workflow
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Exports.Create(r.Context(), in)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
	mux.Handle(
		"POST /internal/v1/export-snapshots/{id}/page",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in wire.SnapshotQuery
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Exports.Page(r.Context(), in)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
	mux.Handle(
		"POST /internal/v1/export-snapshots/{id}/inclusion",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in wire.InclusionQuery
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Exports.Inclusion(r.Context(), in)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives", "media"),
	)
	mux.Handle(
		"PUT /internal/v1/export-snapshots/{id}/close",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var in wire.Workflow
			if err := decode(w, r, &in); err != nil {
				return err
			}
			if in.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Exports.Close(r.Context(), in)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
}
