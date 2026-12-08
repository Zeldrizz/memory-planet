package transport

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"memoryplanet/media/internal/archiveio"
	"memoryplanet/media/internal/upload"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"net/url"
)

type ImportFiles interface {
	Write(context.Context, string, string, string, string, int64, int64, io.Reader) (archiveio.FileReceipt, error)
}

func (s Server) importFileRoutes(mux *http.ServeMux) {
	mux.Handle(
		"PUT /internal/v1/archive-storage/{id}/files/{upload_id}/content",
		identitytls.Permit(http.HandlerFunc(s.importFile), "archives"),
	)
}
func (s Server) importFile(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(
		correlation.With(r.Context(), r.Header.Get("X-Request-ID")),
		30*time.Minute,
	)
	defer cancel()
	w.Header().Set("X-Request-ID", correlation.From(ctx))
	w.Header().Set("Cache-Control", "no-store")
	query, err := url.ParseQuery(r.URL.RawQuery)
	owners := query["owner_id"]
	if err != nil || len(owners) != 1 || !upload.ValidID(owners[0]) {
		s.problem(w, fault.New("invalid_request"))
		return
	}
	owner := owners[0]
	generation, err := strconv.ParseInt(query.Get("generation"), 10, 64)
	if err != nil || generation < 1 || r.ContentLength < 1 || r.ContentLength > archiveio.MaxBytes {
		s.problem(w, fault.New("invalid_request"))
		return
	}
	if r.Header.Get("Content-Type") != "application/octet-stream" {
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
	out, err := s.ImportFiles.Write(
		ctx,
		owner,
		r.PathValue("id"),
		r.PathValue("upload_id"),
		r.Header.Get("X-Import-Attempt"),
		generation,
		r.ContentLength,
		http.MaxBytesReader(w, r.Body, archiveio.MaxBytes),
	)
	if err != nil {
		s.problem(w, err)
		return
	}
	_ = servicehttp.JSON(w, 200, out)
}
