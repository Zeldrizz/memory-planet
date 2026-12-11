package transport

import (
	"context"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
)

func (s Server) contentRoutes(mux *http.ServeMux) {
	for _, pattern := range []string{"GET /internal/v1/public/api/v1/media/{id}/original", "GET /internal/v1/public/api/v1/media/{id}/variants/{variant_id}/content"} {
		mux.Handle(pattern, identitytls.Permit(http.HandlerFunc(s.serveContent), "web-bff"))
	}
}
func (s Server) serveContent(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(correlation.With(r.Context(), r.Header.Get("X-Request-ID")))
	w.Header().Set("X-Request-ID", correlation.From(r.Context()))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	content, e := s.authorizeContent(ctx, r)
	if e != nil {
		s.problem(w, e)
		return
	}
	s.deliverContent(w, r, content, r.PathValue("variant_id"))
}

func (s Server) deliverContent(
	w http.ResponseWriter,
	r *http.Request,
	content processing.Content,
	variant string,
) {
	var e error
	tag := `"sha256:` + content.SHA256 + `"`
	w.Header().Set("ETag", tag)
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	for _, match := range strings.Split(r.Header.Get("If-None-Match"), ",") {
		match = strings.TrimSpace(match)
		if match == "*" || strings.TrimPrefix(match, "W/") == tag {
			w.WriteHeader(304)
			return
		}
	}
	start, end, status := int64(0), content.Bytes-1, 200
	// Byte ranges apply to GET. HEAD describes the complete representation
	// after the same fresh authorization and conditional checks.
	rng := ""
	if r.Method == http.MethodGet {
		rng = r.Header.Get("Range")
		if value := r.Header.Get("If-Range"); value != "" && value != tag {
			rng = ""
		}
	}
	if rng != "" && !strings.Contains(rng, ",") {
		start, end, e = parseRange(rng, content.Bytes)
		if e != nil {
			if fault.Code(e) == "range_unsatisfiable" {
				w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(content.Bytes, 10))
				w.WriteHeader(416)
			} else {
				s.problem(w, e)
			}
			return
		}
		status = 206
	}
	w.Header().Set("Content-Type", content.Mime)
	disposition := "inline"
	if content.Attachment || variant == "" {
		disposition = "attachment"
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	}
	w.Header().
		Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": content.Filename}))
	length := end - start + 1
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if status == 206 {
		w.Header().
			Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10)+"/"+strconv.FormatInt(content.Bytes, 10))
	}
	if r.Method == "HEAD" {
		w.WriteHeader(status)
		return
	}
	select {
	case s.Streams <- struct{}{}:
		defer func() { <-s.Streams }()
	default:
		w.Header().Del("Content-Length")
		s.problem(w, fault.New("dependency_unavailable"))
		return
	}
	streaming, stop := context.WithTimeout(r.Context(), 30*time.Minute)
	defer stop()
	storageRange := ""
	if status == 206 {
		storageRange = "bytes=" + strconv.FormatInt(start, 10) + "-" + strconv.FormatInt(end, 10)
	}
	source, info, e := s.Blobs.Read(streaming, content.Key, storageRange)
	if e != nil {
		w.Header().Del("Content-Length")
		s.problem(w, e)
		return
	}
	defer source.Close()
	if info.Bytes != length {
		w.Header().Del("Content-Length")
		s.problem(w, fault.New("dependency_unavailable"))
		return
	}
	w.WriteHeader(status)
	copied, e := io.CopyBuffer(w, io.LimitReader(source, length), make([]byte, 64<<10))
	if e == nil && copied != length {
		e = io.ErrUnexpectedEOF
	}
	if e != nil {
		s.Logger.With(diagnostics.Cause(e)).
			Warn("media transfer interrupted", "request_id", w.Header().Get("X-Request-ID"))
	}
}

func parseRange(value string, size int64) (int64, int64, error) {
	if !strings.HasPrefix(value, "bytes=") {
		return 0, 0, fault.New("invalid_range_syntax")
	}
	pair := strings.Split(strings.TrimPrefix(value, "bytes="), "-")
	if len(pair) != 2 {
		return 0, 0, fault.New("invalid_range_syntax")
	}
	parse := func(v string) (int64, error) {
		if v == "" || strings.Trim(v, "0123456789") != "" {
			return 0, fault.New("invalid_range_syntax")
		}
		n, e := strconv.ParseInt(v, 10, 64)
		if e != nil {
			return 0, fault.New("invalid_range_syntax")
		}
		return n, nil
	}
	if pair[0] == "" {
		n, e := parse(pair[1])
		if e != nil {
			return 0, 0, e
		}
		if n == 0 || size == 0 {
			return 0, 0, fault.New("range_unsatisfiable")
		}
		return max(int64(0), size-n), size - 1, nil
	}
	start, e := parse(pair[0])
	if e != nil {
		return 0, 0, e
	}
	end := size - 1
	if pair[1] != "" {
		end, e = parse(pair[1])
		if e != nil {
			return 0, 0, e
		}
	}
	if start >= size || end < start {
		return 0, 0, fault.New("range_unsatisfiable")
	}
	return start, min(end, size-1), nil
}
