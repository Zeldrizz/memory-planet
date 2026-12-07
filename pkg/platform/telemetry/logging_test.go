package telemetry

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"memoryplanet/platform/diagnostics"
)

func TestRequestLogSeverityAndPrivateData(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	samples := []struct {
		status int
		level  string
	}{
		{http.StatusOK, "INFO"},
		{http.StatusMovedPermanently, "INFO"},
		{http.StatusBadRequest, "WARN"},
		{http.StatusServiceUnavailable, "ERROR"},
	}

	for _, sample := range samples {
		t.Run(strconv.Itoa(sample.status), func(t *testing.T) {
			var output bytes.Buffer
			slog.SetDefault(diagnostics.NewLogger(&output, "test-service"))

			mux := http.NewServeMux()
			mux.HandleFunc("GET /objects/{id}", func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(sample.status)
				_, _ = w.Write([]byte("private-body"))
			})

			request := httptest.NewRequest(
				http.MethodGet,
				"/objects/private-object?token=private-token&email=private@example.test",
				strings.NewReader("private-request-body"),
			)
			request.Header.Set("Authorization", "Bearer private-credential")
			request.Header.Set("X-CSRF-Token", "private-csrf-token")
			request.AddCookie(&http.Cookie{Name: "mp_session", Value: "private-session-id"})
			response := httptest.NewRecorder()
			New().HTTP(mux).ServeHTTP(response, request)

			var record map[string]any
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			expected := map[string]any{
				"level":  sample.level,
				"status": float64(sample.status),
				"route":  "GET /objects/{id}",
			}
			for field, value := range expected {
				if record[field] != value {
					t.Errorf("field %q = %v, want %v", field, record[field], value)
				}
			}

			privateValues := []string{
				"private-object",
				"private-token",
				"private-credential",
				"private-body",
				"private-request-body",
				"private@example.test",
				"private-csrf-token",
				"private-session-id",
			}
			for _, private := range privateValues {
				if strings.Contains(output.String(), private) {
					t.Fatalf("request data exposed in logs: %s", private)
				}
			}

			if response.Code != sample.status || response.Body.String() != "private-body" {
				t.Fatal("logging changed the HTTP response")
			}
		})
	}
}

func TestRequestLogPreservesStatusCommittedByFlush(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	var output bytes.Buffer
	slog.SetDefault(diagnostics.NewLogger(&output, "test-service"))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusInternalServerError)
	})

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/objects", nil)
	New().HTTP(handler).ServeHTTP(response, request)

	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || record["status"] != float64(response.Code) {
		t.Fatalf("committed status differs: response=%d log=%v", response.Code, record["status"])
	}
	if !response.Flushed || record["level"] != "INFO" {
		t.Fatal("flush or request severity changed")
	}
}
