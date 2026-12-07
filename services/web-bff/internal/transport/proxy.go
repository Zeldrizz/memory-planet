package transport

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"memoryplanet/platform/fault"
	"memoryplanet/web-bff/internal/upstream"
)

func responseHeaders(w http.ResponseWriter, headers http.Header) {
	for _, name := range []string{"Content-Type", "Content-Length", "ETag", "Last-Modified", "Accept-Ranges", "Content-Range", "Content-Disposition", "Content-Security-Policy", "Cross-Origin-Resource-Policy", "Location", "Retry-After"} {
		if value := headers.Get(name); value != "" {
			w.Header().Set(name, value)
		}
	}
}
func send(w http.ResponseWriter, out upstream.Response) error {
	responseHeaders(w, out.Header)
	w.WriteHeader(out.Status)
	if out.Status == 204 {
		return nil
	}
	_, _ = w.Write(out.Body)
	return nil
}
func (s *Server) stream(w http.ResponseWriter, r *http.Request, owner, path, authorization string, observe func(string)) error {
	select {
	case s.Streams <- struct{}{}:
		defer func() { <-s.Streams }()
	default:
		return fault.New("dependency_unavailable")
	}
	response, err := s.Clients[owner].Open(r.Context(), r.Method, path, authorization, nil, s.headers(r))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	// A range outside the representation still carries Content-Range: bytes */N.
	if response.StatusCode >= 400 && response.StatusCode != 416 {
		data, err := io.ReadAll(io.LimitReader(response.Body, (64<<10)+1))
		if err != nil || len(data) > 64<<10 {
			return fault.New("dependency_unavailable")
		}
		return upstream.Failure(response.StatusCode, data)
	}
	switch response.StatusCode {
	case 200, 206, 304, 416:
	default:
		return fault.New("dependency_unavailable")
	}
	responseHeaders(w, response.Header)
	w.WriteHeader(response.StatusCode)
	if r.Method == "HEAD" || response.StatusCode == 304 {
		return nil
	}
	outcome := "upstream_error"
	defer func() {
		if observe != nil && response.StatusCode != 416 {
			observe(outcome)
		}
	}()
	controller := http.NewResponseController(w)
	buffer := make([]byte, 64<<10)
	for {
		n, readErr := response.Body.Read(buffer)
		if n > 0 {
			_ = controller.SetWriteDeadline(time.Now().Add(30 * time.Second))
			if _, err = w.Write(buffer[:n]); err != nil {
				outcome = "client_closed"
				return nil
			}
		}
		if readErr != nil {
			_ = controller.SetWriteDeadline(time.Time{})
			if readErr == io.EOF {
				outcome = "completed"
			}
			if readErr != io.EOF {
				if errors.Is(r.Context().Err(), context.Canceled) {
					outcome = "client_closed"
				} else {
					outcome = "upstream_error"
					s.Logger.Warn("content stream interrupted", "dependency", owner, "route", r.Pattern)
				}
			}
			// Headers have been sent; a second JSON error would corrupt the media body.
			return nil
		}
	}
}
