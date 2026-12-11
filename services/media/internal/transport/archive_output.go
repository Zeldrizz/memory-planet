package transport

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ArchiveOutputs interface {
	Download(context.Context, string, string, string, int64) (processing.Content, error)
	Allocate(context.Context, wire.OutputRequest) (wire.Output, error)
	Write(context.Context, string, string, string, int64, int64, io.Reader) (wire.Output, error)
}

func (s Server) archiveOutputRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/archive-storage/{id}/outputs/{output_id}/download",
		identitytls.Permit(http.HandlerFunc(s.archiveDownload), "archives"),
	)

	mux.Handle(
		"POST /internal/v1/archive-storage/{id}/outputs",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var q wire.OutputRequest
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.ArchiveOutputs.Allocate(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
	mux.Handle(
		"PUT /internal/v1/archive-storage/{id}/outputs/{output_id}/content",
		identitytls.Permit(http.HandlerFunc(s.archiveOutput), "archives"),
	)
}
func (s Server) archiveOutput(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(correlation.With(r.Context(), r.Header.Get("X-Request-ID")))
	w.Header().Set("X-Request-ID", correlation.From(r.Context()))
	w.Header().Set("Cache-Control", "no-store")
	owner, err := requestOwner(r, "")
	if err != nil {
		s.problem(w, err)
		return
	}
	generation, err := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if err != nil || generation < 1 || r.ContentLength < 1 || r.ContentLength > 32<<30 {
		s.problem(w, fault.New("invalid_request"))
		return
	}
	if r.Header.Get("Content-Type") != "application/zip" {
		s.problem(w, fault.New("unsupported_media_type"))
		return
	}
	select {
	case s.Streams <- struct{}{}:
		defer func() { <-s.Streams }()
	default:
		s.problem(w, fault.New("dependency_unavailable"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	out, err := s.ArchiveOutputs.Write(
		ctx,
		r.PathValue("id"),
		r.PathValue("output_id"),
		owner,
		generation,
		r.ContentLength,
		http.MaxBytesReader(w, r.Body, 32<<30),
	)
	if err != nil {
		s.problem(w, err)
		return
	}
	_ = servicehttp.JSON(w, 200, out)
}

func (s Server) archiveDownload(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(correlation.With(r.Context(), r.Header.Get("X-Request-ID")))
	w.Header().Set("X-Request-ID", correlation.From(r.Context()))
	w.Header().Set("Cache-Control", "no-store")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		s.problem(w, fault.New("authentication_required"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	claims, err := s.Authority.Authorize(ctx, token, r.TLS, "media:archive-access")
	if err != nil {
		s.problem(w, err)
		return
	}
	generation, err := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if err != nil || generation < 1 {
		s.problem(w, fault.New("invalid_request"))
		return
	}
	content, err := s.ArchiveOutputs.Download(
		ctx,
		r.PathValue("id"),
		r.PathValue("output_id"),
		claims.Subject,
		generation,
	)
	if err != nil {
		s.problem(w, err)
		return
	}
	info, err := s.Blobs.Head(ctx, content.Key)
	if err != nil {
		s.problem(w, err)
		return
	}
	if info.Bytes != content.Bytes {
		s.problem(w, fault.New("storage_integrity_error"))
		return
	}
	s.deliverContent(w, r, content, "")
}
