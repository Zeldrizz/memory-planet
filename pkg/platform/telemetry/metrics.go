// Package telemetry contains process-local technical metrics. Labels never
// contain user IDs, URLs, database strings, object keys or request payloads.
package telemetry

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry    *prometheus.Registry
	Requests    *prometheus.CounterVec
	Duration    *prometheus.HistogramVec
	Jobs        *prometheus.CounterVec
	Active      *prometheus.GaugeVec
	JobDuration *prometheus.HistogramVec
	ClaimErrors prometheus.Counter
	Events      *prometheus.CounterVec
	Readiness   prometheus.Gauge
}

func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		Requests: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "memoryplanet_service_requests_total",
				Help: "Internal HTTP requests by route, method and status.",
			},
			[]string{"route", "method", "status"},
		),
		Duration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "memoryplanet_service_request_seconds",
				Help:    "Internal HTTP duration, including streamed content.",
				Buckets: []float64{.01, .05, .1, .25, .5, 1, 2, 5, 10, 30, 120},
			},
			[]string{"route", "method"},
		),
		Jobs: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "memoryplanet_service_jobs_total",
				Help: "Finished job attempts by registered kind and outcome.",
			},
			[]string{"kind", "outcome"},
		),
		Active: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "memoryplanet_service_jobs_active",
				Help: "Currently running local job attempts.",
			},
			[]string{"kind"},
		),
		JobDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "memoryplanet_service_job_seconds",
				Help:    "Job attempt duration.",
				Buckets: []float64{.1, 1, 5, 15, 60, 300, 1800},
			},
			[]string{"kind"},
		),
		ClaimErrors: prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: "memoryplanet_service_job_claim_errors_total",
				Help: "Failures to claim local work.",
			},
		),
		Events: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "memoryplanet_service_events_total",
				Help: "Event processing and publication outcomes.",
			},
			[]string{"operation", "outcome"},
		),
		Readiness: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Name: "memoryplanet_service_ready",
				Help: "Last private readiness result, one when ready.",
			},
		),
	}
	m.Registry.MustRegister(
		m.Requests,
		m.Duration,
		m.Jobs,
		m.Active,
		m.JobDuration,
		m.ClaimErrors,
		m.Events,
		m.Readiness,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

var once sync.Once
var process *Metrics

func Default() *Metrics {
	once.Do(func() {
		process = New()
	})

	return process
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(
		m.Registry,
		promhttp.HandlerOpts{
			Timeout:             2 * time.Second,
			MaxRequestsInFlight: 2,
			EnableOpenMetrics:   true,
		},
	)
}

func (m *Metrics) Started(kind string) {
	m.Active.WithLabelValues(kind).Inc()
}

func (m *Metrics) Finished(kind, outcome string, duration time.Duration) {
	m.Active.WithLabelValues(kind).Dec()
	m.Jobs.WithLabelValues(kind, outcome).Inc()
	m.JobDuration.WithLabelValues(kind).Observe(duration.Seconds())
}

func (m *Metrics) ClaimFailed() {
	m.ClaimErrors.Inc()
}
