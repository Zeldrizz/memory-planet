package transport

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"memoryplanet/platform/correlation"
	"memoryplanet/platform/telemetry"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type metrics struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	streams  *prometheus.CounterVec
}

func newMetrics() *metrics {
	m := &metrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "memoryplanet_bff_requests_total",
				Help: "Public facade requests by bounded route and status.",
			},
			[]string{"route", "method", "status"},
		),
		streams: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "memoryplanet_bff_media_streams_total",
				Help: "Media body transfers after headers, by bounded route and outcome.",
			},
			[]string{"route", "outcome"},
		),
		duration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "memoryplanet_bff_request_seconds",
				Help:    "Public facade request duration including stream delivery.",
				Buckets: []float64{.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 120},
			},
			[]string{"route", "method"},
		),
	}
	m.registry.MustRegister(m.requests, m.duration, m.streams)

	return m
}

func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

type measuredWriter struct {
	http.ResponseWriter
	status int
}

func (w *measuredWriter) WriteHeader(status int) {
	if status >= 100 && status < 200 {
		w.ResponseWriter.WriteHeader(status)
		return
	}

	if w.status == 0 {
		w.status = status
		w.ResponseWriter.WriteHeader(status)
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

func (m *metrics) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		measured := &measuredWriter{ResponseWriter: w}
		start := time.Now()
		completed := false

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

			status := measured.status
			if status == 0 && completed {
				status = http.StatusOK
			}
			duration := time.Since(start)

			message := "public request completed"
			level := telemetry.HTTPLogLevel(status)
			if !completed {
				// A panic or aborted stream must not invent a successful response.
				// Preserve an already committed status and let net/http handle the exit.
				message = "public request interrupted"
				level = slog.LevelError
			}

			if route != "GET /metrics" && route != "GET /health/live" && route != "GET /health/ready" {
				slog.LogAttrs(
					r.Context(),
					level,
					message,
					slog.String("correlation_id", correlation.From(r.Context())),
					slog.String("traceparent", telemetry.TraceParent(r.Context())),
					slog.String("route", route),
					slog.String("method", method),
					slog.Int("status", status),
					slog.Int64("duration_ms", duration.Milliseconds()),
				)
			}

			m.requests.WithLabelValues(route, method, strconv.Itoa(status)).Inc()
			m.duration.WithLabelValues(route, method).Observe(duration.Seconds())
		}()

		next.ServeHTTP(measured, r)
		completed = true
	})
}
