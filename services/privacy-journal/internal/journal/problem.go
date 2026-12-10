package journal

import (
	"encoding/json"
	"net/http"
	"slices"

	"github.com/google/uuid"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/identitytls"
)

func journalProblem(w http.ResponseWriter, r *http.Request, status int) {
	code := "internal_error"
	switch status {
	case http.StatusBadRequest:
		code = "invalid_request"
	case http.StatusForbidden:
		code = "forbidden"
	case http.StatusNotFound:
		code = "not_found"
	case http.StatusConflict:
		code = "conflict"
	case http.StatusServiceUnavailable:
		code = "dependency_unavailable"
	}
	id, err := uuid.Parse(correlation.From(r.Context()))
	if err != nil || id == uuid.Nil {
		id = uuid.New()
	}
	body := struct {
		Type      string `json:"type"`
		Title     string `json:"title"`
		Status    int    `json:"status"`
		Code      string `json:"code"`
		RequestID string `json:"request_id"`
	}{Type: "about:blank", Title: http.StatusText(status), Status: status, Code: code, RequestID: id.String()}
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Request-ID", id.String())
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// Certificate verification stays in the common TLS identity parser. The
// journal supplies its own denial body to honor the service's Problem schema.
func journalPermit(next http.Handler, identities ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, err := identitytls.Identity(r.TLS)
		if err != nil || !slices.Contains(identities, peer) {
			journalProblem(w, r, http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
