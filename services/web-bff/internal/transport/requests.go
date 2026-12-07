package transport

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"

	"github.com/google/uuid"

	commandwire "memoryplanet/contracts/command"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/securetoken"
)

func resourceID(value string) (string, error) {
	id, e := uuid.Parse(value)
	if e != nil {
		return "", fault.New("invalid_request")
	}
	return id.String(), nil
}

func version(r *http.Request, kind, id string) (int64, error) {
	h := r.Header.Get("If-Match")
	if h == "" {
		return 0, fault.New("precondition_required")
	}
	prefix := `"` + kind + ":" + id + ":"
	if !strings.HasPrefix(h, prefix) || !strings.HasSuffix(h, `"`) {
		return 0, fault.New("invalid_request")
	}
	v, e := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(h, prefix), `"`), 10, 64)
	if e != nil || v < 1 {
		return 0, fault.New("invalid_request")
	}
	return v, nil
}

func etag(w http.ResponseWriter, kind, id string, v int64) {
	w.Header().Set("ETag", `"`+kind+":"+id+":"+strconv.FormatInt(v, 10)+`"`)
}

func command(r *http.Request, body any) (commandwire.Metadata, error) {
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 1 || len(key) > 128 || strings.ContainsAny(key, "\r\n") {
		return commandwire.Metadata{}, fault.New("precondition_required")
	}
	encoded, e := json.Marshal(struct {
		Body    any    `json:"body"`
		Version string `json:"version"`
	}{body, r.Header.Get("If-Match")})
	if e != nil {
		return commandwire.Metadata{}, e
	}
	return commandwire.Metadata{

		Scope: r.Method + " " + r.URL.Path,
		Key:   key,
		Hash:  securetoken.Hash(string(encoded)),
	}, nil
}

func readJSON(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return nil, fault.New("unsupported_media_type")
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			return nil, fault.New("payload_too_large")
		}
		return nil, fault.New("invalid_request")
	}
	if !json.Valid(data) {
		return nil, fault.New("invalid_request")
	}
	return data, nil
}
func decodeBytes(data []byte, target any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(target) != nil {
		return fault.New("invalid_request")
	}
	return nil
}
func equalCSRF(a, b string) bool { return a != "" && securetoken.Equal(a, b) }
func (s *Server) headers(r *http.Request) http.Header {
	h := make(http.Header)
	for _, name := range []string{"Content-Type", "If-Match", "Idempotency-Key", "Range", "If-Range", "If-None-Match", "If-Modified-Since"} {
		if value := r.Header.Get(name); value != "" {
			h.Set(name, value)
		}
	}
	h.Set("X-Client-IP", s.remoteIP(r))
	return h
}
func (s *Server) remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return "0.0.0.0"
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return "0.0.0.0"
	}
	trusted := func(value netip.Addr) bool {
		for _, prefix := range s.Config.TrustedProxies {
			if prefix.Contains(value.Unmap()) {
				return true
			}
		}
		return false
	}
	forwarded := r.Header.Get("X-Forwarded-For")
	if !trusted(ip) || len(forwarded) > 1024 {
		return ip.String()
	}
	parts := strings.Split(forwarded, ",")
	for i := len(parts) - 1; i >= 0; i-- {
		candidate, err := netip.ParseAddr(strings.TrimSpace(parts[i]))
		if err != nil {
			return ip.String()
		}
		if !trusted(candidate) {
			return candidate.String()
		}
	}
	return ip.String()
}
