package diagnostics

import (
	"bytes"
	"context"
	"log"
	"log/slog"
)

// HTTPErrorLog keeps net/http diagnostics in the shared JSON format without
// exposing remote addresses, certificate contents or values passed to panic.
// These unstructured messages cannot be safely retained verbatim.
func HTTPErrorLog(logger *slog.Logger) *log.Logger {
	return log.New(httpErrorWriter{logger: logger}, "", 0)
}

type httpErrorWriter struct {
	logger *slog.Logger
}

func (w httpErrorWriter) Write(record []byte) (int, error) {
	level := slog.LevelError
	kind := "http_server"

	switch {
	case bytes.HasPrefix(record, []byte("http: TLS handshake error")):
		level = slog.LevelWarn
		kind = "tls_handshake"
	case bytes.HasPrefix(record, []byte("http: panic serving")):
		kind = "handler_panic"
	}

	w.logger.Log(context.Background(), level, "http server diagnostic", "failure_class", kind)
	return len(record), nil
}
