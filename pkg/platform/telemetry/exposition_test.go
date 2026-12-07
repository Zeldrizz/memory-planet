package telemetry

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHandlerNegotiatesOpenMetricsAndExportsRuntime(t *testing.T) {
	request := httptest.NewRequest("GET", "/metrics", nil)
	request.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
	response := httptest.NewRecorder()
	New().Handler().ServeHTTP(response, request)
	if response.Code != 200 || !strings.Contains(response.Header().Get("Content-Type"), "application/openmetrics-text") {
		t.Fatalf("OpenMetrics negotiation failed: %d %s", response.Code, response.Header().Get("Content-Type"))
	}
	body := response.Body.String()
	for _, expected := range []string{"go_goroutines", "go_memstats_alloc_bytes", "process_cpu_seconds", "# EOF"} {
		if !strings.Contains(body, expected) {
			t.Fatalf("missing runtime/exposition field %s", expected)
		}
	}
}
