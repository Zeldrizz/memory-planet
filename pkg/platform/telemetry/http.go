package telemetry

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"memoryplanet/platform/correlation"
)

// HTTPLogLevel applies the same request severity policy to public and internal APIs.
func HTTPLogLevel(status int) slog.Level {
	switch {
	case status >= http.StatusInternalServerError:
		return slog.LevelError
	case status >= http.StatusBadRequest:
		return slog.LevelWarn
	default:
		return slog.LevelInfo
	}
}

type measuredWriter struct {
	http.ResponseWriter
	status int
}

func (w *measuredWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 {
		w.ResponseWriter.WriteHeader(code)
		return
	}

	if w.status == 0 {
		w.status = code
		w.ResponseWriter.WriteHeader(code)
	}
}

func (w *measuredWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}

	return w.ResponseWriter.Write(data)
}

func (w *measuredWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *measuredWriter) FlushError() error {
	if err := http.NewResponseController(w.ResponseWriter).Flush(); err != nil {
		return err
	}

	// A successful flush commits an implicit 200 when no header was written.
	if w.status == 0 {
		w.status = http.StatusOK
	}

	return nil
}

func (m *Metrics) HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := correlation.With(r.Context(), r.Header.Get("X-Request-ID"))
		ctx, span := Start(ctx, r.Header.Get("traceparent"))
		r = r.WithContext(ctx)
		response := &measuredWriter{ResponseWriter: w}
		started := time.Now()

		defer func() {
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}

			method := r.Method
			switch method {
			case "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS":
			default:
				method = "OTHER"
			}

			status := response.status
			if status == 0 {
				status = http.StatusOK
			}
			duration := time.Since(started)

			m.Requests.WithLabelValues(route, method, strconv.Itoa(status)).Inc()
			m.Duration.WithLabelValues(route, method).Observe(duration.Seconds())

			if route != "GET /health/live" && route != "GET /health/ready" {
				slog.LogAttrs(
					ctx,
					HTTPLogLevel(status),
					"internal request completed",
					slog.String("correlation_id", correlation.From(ctx)),
					slog.String("trace_id", span.TraceID),
					slog.String("span_id", span.ID),
					slog.String("parent_span_id", span.Parent),
					slog.String("route", route),
					slog.String("method", method),
					slog.Int("status", status),
					slog.Int64("duration_ms", duration.Milliseconds()),
				)
			}
		}()

		next.ServeHTTP(response, r)
	})
}

type Transport struct{ Base http.RoundTripper }

func (t Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx := r.Context()
	if correlation.From(ctx) == "" {
		ctx = correlation.With(ctx, "")
	}

	clone := r.Clone(ctx)
	clone.Header = r.Header.Clone()
	clone.Header.Set("X-Request-ID", correlation.From(ctx))
	clone.Header.Set("traceparent", TraceParent(ctx))

	// Baggage may contain arbitrary personal data; only the opaque span crosses.
	clone.Header.Del("baggage")
	clone.Header.Del("tracestate")

	return t.Base.RoundTrip(clone)
}

// CloseIdleConnections preserves the lifecycle contract of http.Client.
func (t Transport) CloseIdleConnections() {
	if closer, ok := t.Base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}
