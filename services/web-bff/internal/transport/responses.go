package transport

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
)

func decode(w http.ResponseWriter, r *http.Request, target any) error {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return fault.New("unsupported_media_type")
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err = d.Decode(target); err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			return fault.New("payload_too_large")
		}
		return fault.New("invalid_request")
	}
	if err = d.Decode(&struct{}{}); err != io.EOF {
		return fault.New("invalid_request")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) error {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if status == http.StatusNoContent {
		return nil
	}
	return json.NewEncoder(w).Encode(value)
}

func (s *Server) problem(w http.ResponseWriter, err error) {
	code := fault.Code(err)
	status := 500
	switch code {
	case "invalid_request", "invalid_cursor", "invalid_range_syntax", "invalid_token":
		status = 400
	case "authentication_required", "invalid_credentials":
		status = 401
	case "csrf_failed", "operation_not_allowed", "email_verification_required", "account_blocked":
		status = 403
	case "resource_not_found":
		status = 404
	case "state_conflict",
		"idempotency_conflict",
		"category_not_empty",
		"quota_exceeded",
		"media_limit_exceeded",
		"archive_capacity_exceeded",
		"empty_published_memory":
		status = 409
	case "operation_expired":
		status = 410
	case "version_conflict":
		status = 412
	case "payload_too_large":
		status = 413
	case "unsupported_media_type":
		status = 415
	case "validation_failed":
		status = 422
	case "precondition_required":
		status = 428
	case "rate_limited":
		status = 429
		w.Header().Set("Retry-After", "60")
	case "dependency_unavailable":
		status = 503
	}
	body := map[string]any{
		"type":       "urn:memory-planet:problem:" + code,
		"title":      http.StatusText(status),
		"status":     status,
		"code":       code,
		"request_id": w.Header().Get("X-Request-ID"),
	}
	var application *fault.Error
	if errors.As(err, &application) && len(application.Fields) > 0 {
		body["field_errors"] = application.Fields
	}
	if status >= 500 {
		s.Logger.With(diagnostics.Cause(err)).
			Error("operation failed", "request_id", w.Header().Get("X-Request-ID"), "error_code", code)
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
