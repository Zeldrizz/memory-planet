package transport

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	wire "memoryplanet/contracts/archives"
	uploads "memoryplanet/contracts/uploads"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ImportSources interface {
	Prepare(context.Context, wire.ImportSourceRequest) (processing.Upload, error)
	Read(context.Context, wire.Workflow) (processing.Upload, error)
	Content(context.Context, wire.Workflow) (processing.Content, error)
	Access(context.Context, wire.Workflow, string, string, bool) (uploads.Access, error)
}

func (s Server) importSourceRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(fn), "archives"))
	}
	route(
		"PUT /internal/v1/archive-storage/{id}/import-upload",
		func(w http.ResponseWriter, r *http.Request) error {
			var q wire.ImportSourceRequest
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.ImportSources.Prepare(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		},
	)
	route(
		"POST /internal/v1/archive-storage/{id}/import-upload",
		func(w http.ResponseWriter, r *http.Request) error {
			var q wire.Workflow
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.ImportSources.Read(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		},
	)
	// The stream is bounded by the caller deadline and size. Object keys stay
	// inside Media; every fresh read requires the current import proof.
	mux.Handle(
		"POST /internal/v1/archive-storage/{id}/import-content",
		identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := s.streamImportSource(w, r); err != nil {
				s.problem(w, err)
			}
		}), "archives"),
	)
}
func (s Server) streamImportSource(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	r = r.WithContext(ctx)
	var q wire.Workflow
	if err := decode(w, r, &q); err != nil {
		return err
	}
	if q.ID != r.PathValue("id") {
		return fault.New("invalid_request")
	}
	select {
	case s.Streams <- struct{}{}:
		defer func() { <-s.Streams }()
	default:
		return fault.New("rate_limited")
	}
	out, err := s.ImportSources.Content(r.Context(), q)
	if err != nil {
		return err
	}
	stream, info, err := s.Blobs.Read(r.Context(), out.Key, "")
	if err != nil {
		return err
	}
	defer stream.Close()
	if info.Bytes != out.Bytes {
		return fault.New("storage_integrity_error")
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Length", strconv.FormatInt(out.Bytes, 10))
	w.Header().Set("X-Content-SHA256", out.SHA256)
	n, err := io.CopyBuffer(w, io.LimitReader(stream, out.Bytes), make([]byte, 64<<10))
	if err != nil || n != out.Bytes {
		panic(http.ErrAbortHandler)
	}
	return nil
}
