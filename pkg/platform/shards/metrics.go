package shards

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type routerMetrics struct {
	transactions     *prometheus.CounterVec
	prepared         *prometheus.CounterVec
	preparedDuration *prometheus.HistogramVec
	duration         *prometheus.HistogramVec
	connections      *prometheus.Desc
	connectionsLimit *prometheus.Desc
	shardAdmission   *prometheus.Desc
	admission        *prometheus.Desc
	admissionLimit   *prometheus.Desc
}

func newRouterMetrics() *routerMetrics {
	return &routerMetrics{
		prepared: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "memoryplanet_shard_prepared_attempts_total",
			Help: "Two-phase participant operations by physical shard, phase and outcome.",
		}, []string{"shard", "phase", "outcome"}),
		preparedDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "memoryplanet_shard_prepared_seconds",
			Help:    "Two-phase participant operation duration including admission and connection acquisition.",
			Buckets: []float64{.001, .005, .01, .02, .05, .1, .25, .5, 1, 5},
		}, []string{"shard", "phase"}),
		transactions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "memoryplanet_shard_transactions_total",
			Help: "Owner-scoped transaction attempts, including admission and route rejections.",
		}, []string{"shard", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "memoryplanet_shard_transaction_seconds",
			Help:    "Owner-scoped transaction duration including admission and connection acquisition.",
			Buckets: []float64{.001, .005, .01, .02, .05, .1, .25, .5, 1, 5},
		}, []string{"shard"}),
		connections:      prometheus.NewDesc("memoryplanet_shard_connections", "Process-local pool connections by physical shard and state.", []string{"shard", "state"}, nil),
		connectionsLimit: prometheus.NewDesc("memoryplanet_shard_connections_limit", "Process-local connection limit for each physical shard.", []string{"shard"}, nil),
		shardAdmission:   prometheus.NewDesc("memoryplanet_shard_admission_used", "Admitted requests for each physical shard.", []string{"shard"}, nil),
		admission:        prometheus.NewDesc("memoryplanet_shard_router_admission_used", "Process-wide active or queued shard requests.", []string{"state"}, nil),
		admissionLimit:   prometheus.NewDesc("memoryplanet_shard_router_admission_limit", "Process-wide active or queued request capacity.", []string{"state"}, nil),
	}
}

func (m *routerMetrics) observe(shard string, started time.Time, err error) {
	outcome := "success"
	switch {
	case errors.Is(err, ErrBusy):
		outcome = "busy"
	case errors.Is(err, ErrRouteUnavailable):
		outcome = "route_unavailable"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		outcome = "cancelled"
	case err != nil:
		outcome = "error"
	}
	m.transactions.WithLabelValues(shard, outcome).Inc()
	m.duration.WithLabelValues(shard).Observe(time.Since(started).Seconds())
}

func (m *routerMetrics) observePrepared(shard, phase string, started time.Time, err error) {
	outcome := "success"
	switch {
	case errors.Is(err, ErrPreparedAborted):
		outcome = "aborted"
	case errors.Is(err, ErrPreparedMissing):
		outcome = "missing"
	case errors.Is(err, ErrPreparedConflict):
		outcome = "conflict"
	case errors.Is(err, ErrBusy):
		outcome = "busy"
	case errors.Is(err, ErrRouteUnavailable):
		outcome = "route_unavailable"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		outcome = "cancelled"
	case err != nil:
		outcome = "error"
	}
	m.prepared.WithLabelValues(shard, phase, outcome).Inc()
	m.preparedDuration.WithLabelValues(shard, phase).Observe(time.Since(started).Seconds())
}

// Register the router in the process's private Prometheus registry. Collect
// reads only in-memory pool statistics; scraping never opens N shard sessions.
func (r *Router) Describe(out chan<- *prometheus.Desc) {
	r.metrics.transactions.Describe(out)
	r.metrics.duration.Describe(out)
	r.metrics.prepared.Describe(out)
	r.metrics.preparedDuration.Describe(out)
	for _, desc := range []*prometheus.Desc{r.metrics.connections, r.metrics.connectionsLimit, r.metrics.shardAdmission, r.metrics.admission, r.metrics.admissionLimit} {
		out <- desc
	}
}

func (r *Router) Collect(out chan<- prometheus.Metric) {
	r.metrics.transactions.Collect(out)
	r.metrics.duration.Collect(out)
	r.metrics.prepared.Collect(out)
	r.metrics.preparedDuration.Collect(out)
	for id, target := range r.shards {
		stats := target.pool.Stat()
		for state, value := range map[string]int32{"total": stats.TotalConns(), "acquired": stats.AcquiredConns(), "idle": stats.IdleConns()} {
			out <- prometheus.MustNewConstMetric(r.metrics.connections, prometheus.GaugeValue, float64(value), id, state)
		}
		out <- prometheus.MustNewConstMetric(r.metrics.connectionsLimit, prometheus.GaugeValue, float64(stats.MaxConns()), id)
		out <- prometheus.MustNewConstMetric(r.metrics.shardAdmission, prometheus.GaugeValue, float64(len(target.active)), id)
	}
	for state, queue := range map[string]chan struct{}{"active": r.active, "queued": r.pending} {
		out <- prometheus.MustNewConstMetric(r.metrics.admission, prometheus.GaugeValue, float64(len(queue)), state)
		out <- prometheus.MustNewConstMetric(r.metrics.admissionLimit, prometheus.GaugeValue, float64(cap(queue)), state)
	}
}
