package transport

import (
	"bytes"
	"encoding/json"
	"io"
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
			newMetrics().wrap(mux).ServeHTTP(response, request)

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
	slog.SetDefault(diagnostics.NewLogger(&output, "web-bff"))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Fatal(err)
		}
		w.WriteHeader(http.StatusInternalServerError)
	})

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/objects", nil)
	newMetrics().wrap(handler).ServeHTTP(response, request)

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

func TestServerLogsEarlyRejections(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	s := facade(t, func(_ string, _ http.ResponseWriter, _ *http.Request) {
		t.Fatal("an early rejection must not call an owner")
	})
	handler := s.Handler()

	samples := []struct {
		method, path, route string
		status              int
	}{
		{
			method: http.MethodPost,
			path:   "/api/v1/memories",
			route:  "POST /api/v1/memories",
			status: http.StatusForbidden,
		},
		{
			method: http.MethodOptions,
			path:   "/api/v1/memories",
			route:  "unmatched",
			status: http.StatusForbidden,
		},
		{
			method: http.MethodGet,
			path:   "/api/v1/private-path?token=private-token",
			route:  "unmatched",
			status: http.StatusNotFound,
		},
	}

	for _, sample := range samples {
		t.Run(sample.method, func(t *testing.T) {
			var output bytes.Buffer
			slog.SetDefault(diagnostics.NewLogger(&output, "web-bff"))

			r := httptest.NewRequest(sample.method, sample.path, nil)
			r.Header.Set("Origin", "https://private-origin.test")
			r.Header.Set("Authorization", "Bearer private-credential")
			const incomingID = "aa6ca576-50f1-4a44-813a-b164b8227f77"
			r.Header.Set("X-Request-ID", incomingID)
			r.Header.Set("traceparent", "00-aa6ca57650f14a44813ab164b8227f77-0123456789abcdef-01")
			r.AddCookie(&http.Cookie{Name: "mp_session", Value: "private-session-id"})
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)

			if w.Code != sample.status {
				t.Fatalf("response status=%d want=%d", w.Code, sample.status)
			}

			var record map[string]any
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatalf("rejected request is missing its JSON log: %v", err)
			}

			expected := map[string]any{
				"status":         float64(sample.status),
				"level":          "WARN",
				"route":          sample.route,
				"correlation_id": w.Header().Get("X-Request-ID"),
			}
			for field, value := range expected {
				if record[field] != value {
					t.Errorf("field %q = %v, want %v", field, record[field], value)
				}
			}

			privateValues := []string{
				"private-path",
				"private-token",
				"private-origin",
				"private-credential",
				"private-session-id",
				incomingID,
				"aa6ca57650f14a44813ab164b8227f77",
			}
			for _, private := range privateValues {
				if strings.Contains(output.String(), private) {
					t.Fatalf("request data exposed in logs: %s", private)
				}
			}
		})
	}
}

func TestMetricsPreservesInformationalResponses(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "created")
	})
	server := httptest.NewServer(newMetrics().wrap(handler))
	t.Cleanup(server.Close)

	response, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("response status = %d, want %d", response.StatusCode, http.StatusCreated)
	}
	if string(body) != "created" {
		t.Fatalf("response body = %q, want %q", body, "created")
	}
}

func TestMetricsLogsInterruptedRequestsWithoutFalseSuccess(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, committedStatus := range []int{0, http.StatusAccepted} {
		t.Run(strconv.Itoa(committedStatus), func(t *testing.T) {
			const privateValue = "PRIVATE_PANIC_VALUE"
			var output bytes.Buffer
			slog.SetDefault(diagnostics.NewLogger(&output, "web-bff"))

			mux := http.NewServeMux()
			mux.HandleFunc("GET /objects/{id}", func(w http.ResponseWriter, _ *http.Request) {
				if committedStatus != 0 {
					w.WriteHeader(committedStatus)
				}
				panic(privateValue)
			})

			var recovered any
			func() {
				defer func() { recovered = recover() }()
				request := httptest.NewRequest(http.MethodGet, "/objects/private-object", nil)
				newMetrics().wrap(mux).ServeHTTP(httptest.NewRecorder(), request)
			}()
			if recovered != privateValue {
				t.Fatal("metrics must preserve the panic for net/http to handle")
			}

			var record map[string]any
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record["message"] != "public request interrupted" || record["level"] != "ERROR" ||
				record["status"] != float64(committedStatus) || record["route"] != "GET /objects/{id}" {
				t.Fatalf("interrupted request recorded as successful: %v", record)
			}
			if strings.Contains(output.String(), privateValue) || strings.Contains(output.String(), "private-object") {
				t.Fatal("interrupted request exposed private data")
			}
		})
	}
}
