package transport

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/archiveio"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type ArchiveStorage interface {
	Estimate(context.Context, wire.EstimateRequest) (wire.Estimate, error)
	Reserve(context.Context, wire.ReservationRequest) (wire.Reservation, error)
	Retain(context.Context, wire.Workflow) (wire.CloseReceipt, error)
	Close(context.Context, wire.Workflow) (wire.CloseReceipt, error)
	Resolve(context.Context, wire.SourceRequest) (wire.Source, error)
	Content(context.Context, wire.SourceQuery) (archiveio.Content, error)
}

func (s Server) archiveRoutes(mux *http.ServeMux) {
	mux.Handle(
		"POST /internal/v1/archive-storage/{id}/estimate",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var q wire.EstimateRequest
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Archives.Estimate(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)

	mux.Handle(
		"PUT /internal/v1/archive-storage/{id}/reservation",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var q wire.ReservationRequest
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Archives.Reserve(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
	for _, action := range []string{"retain", "close"} {
		mux.Handle(
			"PUT /internal/v1/archive-storage/{id}/"+action,
			identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
				var q wire.Workflow
				if err := decode(w, r, &q); err != nil {
					return err
				}
				if q.ID != r.PathValue("id") {
					return fault.New("invalid_request")
				}
				var out wire.CloseReceipt
				var err error
				if action == "retain" {
					out, err = s.Archives.Retain(r.Context(), q)
				} else {
					out, err = s.Archives.Close(r.Context(), q)
				}
				if err != nil {
					return err
				}
				return servicehttp.JSON(w, 200, out)
			}), "archives"),
		)
	}
	mux.Handle(
		"POST /internal/v1/archive-storage/{id}/sources",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var q wire.SourceRequest
			if err := decode(w, r, &q); err != nil {
				return err
			}
			if q.ID != r.PathValue("id") {
				return fault.New("invalid_request")
			}
			out, err := s.Archives.Resolve(r.Context(), q)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "archives"),
	)
	mux.Handle(
		"POST /internal/v1/archive-storage/{id}/source-content",
		identitytls.Permit(http.HandlerFunc(s.archiveSource), "archives"),
	)
}

func (s Server) archiveSource(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(correlation.With(r.Context(), r.Header.Get("X-Request-ID")))
	w.Header().Set("X-Request-ID", correlation.From(r.Context()))
	w.Header().Set("Cache-Control", "no-store")
	var q wire.SourceQuery
	if err := decode(w, r, &q); err != nil {
		s.problem(w, err)
		return
	}
	if q.ID != r.PathValue("id") {
		s.problem(w, fault.New("invalid_request"))
		return
	}
	check, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	content, err := s.Archives.Content(check, q)
	cancel()
	if err != nil {
		s.problem(w, err)
		return
	}
	select {
	case s.Streams <- struct{}{}:
		defer func() { <-s.Streams }()
	default:
		s.problem(w, fault.New("dependency_unavailable"))
		return
	}
	ctx, stop := context.WithTimeout(r.Context(), 30*time.Minute)
	defer stop()
	stream, info, err := s.Blobs.Read(ctx, content.Physical.Key, "")
	if err != nil {
		s.problem(w, err)
		return
	}
	defer stream.Close()
	if info.Bytes != content.Source.Bytes {
		s.problem(w, fault.New("dependency_unavailable"))
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(content.Source.Bytes, 10))
	w.Header().Set("X-Content-SHA256", content.Source.SHA256)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	n, err := io.CopyBuffer(w, io.LimitReader(stream, content.Source.Bytes), make([]byte, 64<<10))
	if err == nil && n != content.Source.Bytes {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		s.Logger.With(diagnostics.Cause(err)).
			Warn("archive source stream interrupted", "request_id", correlation.From(r.Context()))
		// Force the consumer to reject a truncated stream, even after headers.
		panic(http.ErrAbortHandler)
	}
}
