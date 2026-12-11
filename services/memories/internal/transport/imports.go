package transport

import (
	"context"
	"net/http"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ImportCommands interface {
	File(context.Context, wire.ImportFileRequest) (uploads.Preparation, error)
	Library(context.Context, wire.ImportLibraryRequest) (wire.ImportLibraryReceipt, error)
	Memory(context.Context, wire.ImportMemoryRequest) (wire.ImportMemoryReceipt, error)
	Close(context.Context, wire.Workflow) (wire.CloseReceipt, error)
}

func (s *Server) importRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(fn), "archives"))
	}
	route("PUT /internal/v1/imports/{id}/library", func(w http.ResponseWriter, r *http.Request) error {
		var input wire.ImportLibraryRequest
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if input.ID != r.PathValue("id") {
			return fault.New("invalid_request")
		}
		out, err := s.Imports.Library(r.Context(), input)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, out)
	})
	route("PUT /internal/v1/imports/{id}/memories/{key}", func(w http.ResponseWriter, r *http.Request) error {
		var input wire.ImportMemoryRequest
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if input.ID != r.PathValue("id") || input.Key != r.PathValue("key") {
			return fault.New("invalid_request")
		}
		out, err := s.Imports.Memory(r.Context(), input)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, out)
	})
	route(
		"PUT /internal/v1/imports/{id}/items/{item_key}/files/{file_key}",
		func(w http.ResponseWriter, r *http.Request) error {
			var input wire.ImportFileRequest
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if input.ID != r.PathValue("id") || input.ItemKey != r.PathValue("item_key") ||
				input.FileKey != r.PathValue("file_key") {
				return fault.New("invalid_request")
			}
			preparation, err := s.Imports.File(r.Context(), input)
			if err != nil {
				return err
			}
			coordinator, err := s.UploadCoordinator(input.OwnerID)
			if err != nil {
				return err
			}
			if err = coordinator.Once(r.Context(), preparation.Fence.UploadID); err != nil {
				return err
			}
			out, err := coordinator.Result(r.Context(), preparation.Fence.UploadID, input.OwnerID)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		},
	)
	route("PUT /internal/v1/imports/{id}/close", func(w http.ResponseWriter, r *http.Request) error {
		var input wire.Workflow
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if input.ID != r.PathValue("id") {
			return fault.New("invalid_request")
		}
		out, err := s.Imports.Close(r.Context(), input)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, out)
	})
}
