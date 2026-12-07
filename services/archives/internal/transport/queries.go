package transport

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

type Queries interface {
	Status(context.Context, identity.AccountStatus, string) (workflow.Status, error)
	ExportList(context.Context, identity.AccountStatus) ([]workflow.Status, error)
	Download(context.Context, identity.AccountStatus, string) (wire.Workflow, wire.Output, error)
}

func (s Server) owner(ctx context.Context, r *http.Request) (identity.AccountStatus, string, error) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return identity.AccountStatus{}, "", fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(ctx, token, r.TLS, "archive:user-command")
	if err != nil {
		return identity.AccountStatus{}, "", err
	}
	status, err := s.Authority.Status(ctx, claims.Subject)
	return status, token, err
}
func (s Server) queryRoutes(mux *http.ServeMux) {
	mux.Handle(
		"GET /internal/v1/public/api/v1/archives/exports",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			status, _, err := s.owner(r.Context(), r)
			if err != nil {
				return err
			}
			out, err := s.Queries.ExportList(r.Context(), status)
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, map[string]any{"items": out})
		}), "web-bff"),
	)
	mux.Handle(
		"GET /internal/v1/public/api/v1/archives/exports/{id}",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			if !workflow.ValidID(r.PathValue("id")) {
				return fault.New("invalid_request")
			}
			status, _, err := s.owner(r.Context(), r)
			if err != nil {
				return err
			}
			out, err := s.Queries.Status(r.Context(), status, r.PathValue("id"))
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, out)
		}), "web-bff"),
	)
	mux.Handle(
		"GET /internal/v1/public/api/v1/archives/exports/{id}/content",
		identitytls.Permit(http.HandlerFunc(s.download), "web-bff"),
	)
}
func (s Server) download(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(correlation.With(r.Context(), r.Header.Get("X-Request-ID")))
	w.Header().Set("X-Request-ID", correlation.From(r.Context()))
	w.Header().Set("Cache-Control", "no-store")
	if !workflow.ValidID(r.PathValue("id")) {
		s.problem(w, fault.New("invalid_request"))
		return
	}
	check, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	status, token, err := s.owner(check, r)
	if err != nil {
		s.problem(w, err)
		return
	}
	workflow, output, err := s.Queries.Download(check, status, r.PathValue("id"))
	if err != nil {
		s.problem(w, err)
		return
	}
	child, err := s.Authority.Exchange(check, token, "media", "media:archive-access")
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
	endpoint := s.MediaURL + "/internal/v1/archive-storage/" + workflow.ID + "/outputs/" + output.ID + "/download?generation=" + strconv.FormatInt(
		workflow.Generation,
		10,
	)
	request, err := http.NewRequestWithContext(ctx, r.Method, endpoint, nil)
	if err != nil {
		s.problem(w, err)
		return
	}
	request.Header.Set("Authorization", "Bearer "+child)
	request.Header.Set("X-Request-ID", correlation.From(ctx))
	for _, header := range []string{"Range", "If-Range", "If-None-Match"} {
		if value := r.Header.Get(header); value != "" {
			request.Header.Set(header, value)
		}
	}
	response, err := s.Stream.Do(request)
	if err != nil {
		s.problem(w, fault.Wrap("dependency_unavailable", err))
		return
	}
	defer response.Body.Close()
	for _, header := range []string{"Content-Type", "Content-Length", "Content-Range", "Content-Disposition", "Content-Security-Policy", "ETag", "Accept-Ranges", "X-Content-Type-Options", "Cross-Origin-Resource-Policy", "Cache-Control"} {
		if value := response.Header.Get(header); value != "" {
			w.Header().Set(header, value)
		}
	}
	w.WriteHeader(response.StatusCode)
	if r.Method == "HEAD" {
		return
	}
	if _, err = io.CopyBuffer(w, response.Body, make([]byte, 64<<10)); err != nil {
		panic(http.ErrAbortHandler)
	}
}
