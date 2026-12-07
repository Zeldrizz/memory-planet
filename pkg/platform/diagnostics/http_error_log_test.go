package diagnostics

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHTTPErrorLogExcludesUnstructuredPrivateData(t *testing.T) {
	samples := []struct {
		name, input, kind, level string
	}{
		{
			name: "tls",
			input: "http: TLS handshake error from 192.0.2.19:1234: " +
				"certificate for private@example.test: PRIVATE_SESSION_TOKEN",
			kind:  "tls_handshake",
			level: "WARN",
		},
		{
			name: "unknown",
			input: "unexpected error: private@example.test " +
				"192.0.2.19 PRIVATE_SESSION_TOKEN\nprivate stack arguments",
			kind:  "http_server",
			level: "ERROR",
		},
	}

	for _, sample := range samples {
		t.Run(sample.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := HTTPErrorLog(NewLogger(&output, "test-service"))
			logger.Print(sample.input)

			assertPrivateHTTPDiagnostic(t, output.String(), sample.kind, sample.level)
		})
	}
}

func TestHTTPHandlerPanicDoesNotExposeValueOrStackArguments(t *testing.T) {
	var output bytes.Buffer
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("private@example.test 192.0.2.19 PRIVATE_SESSION_TOKEN")
	}))
	server.Config.ErrorLog = HTTPErrorLog(NewLogger(&output, "test-service"))
	server.Start()
	defer server.Close()

	response, err := server.Client().Get(server.URL)
	if err == nil {
		response.Body.Close()
		t.Fatal("a handler panic must close the connection")
	}
	// Close waits for the connection handler, including its diagnostic write.
	server.Close()
	assertPrivateHTTPDiagnostic(t, output.String(), "handler_panic", "ERROR")
}

func assertPrivateHTTPDiagnostic(t *testing.T, output, kind, level string) {
	t.Helper()
	for _, secret := range []string{"private@example.test", "192.0.2.19", "PRIVATE_SESSION_TOKEN", "private stack arguments"} {
		if strings.Contains(output, secret) {
			t.Fatalf("HTTP diagnostic exposed private data: %q", secret)
		}
	}

	var record map[string]any
	if err := json.Unmarshal([]byte(output), &record); err != nil {
		t.Fatalf("expected one JSON diagnostic: %v", err)
	}
	if record["failure_class"] != kind || record["level"] != level ||
		record["message"] != "http server diagnostic" || record["service.name"] != "test-service" {
		t.Fatalf("unexpected diagnostic fields: %v", record)
	}
}
