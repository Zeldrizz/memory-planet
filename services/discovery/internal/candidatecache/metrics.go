package candidatecache

import "github.com/prometheus/client_golang/prometheus"

type metrics struct {
	reads, writes, loads *prometheus.CounterVec
	shared               prometheus.Counter
	active               prometheus.Gauge
	waiters              prometheus.Gauge
}

func newMetrics(reg prometheus.Registerer) *metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}
	m := &metrics{
		reads:  outcomeCounter("memoryplanet_discovery_cache_reads_total", "Candidate cache reads by result."),
		writes: outcomeCounter("memoryplanet_discovery_cache_writes_total", "Candidate cache writes by result."),
		loads:  outcomeCounter("memoryplanet_discovery_candidate_loads_total", "Authoritative index loads by result."),
		shared: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "memoryplanet_discovery_candidate_shared_total",
			Help: "Requests served by a coalesced candidate load.",
		}),
		active: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "memoryplanet_discovery_candidate_loads_active",
			Help: "Currently running distinct candidate loads.",
		}),
		waiters: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "memoryplanet_discovery_candidate_requests_active",
			Help: "Requests currently waiting for a candidate result.",
		}),
	}
	reg.MustRegister(m.reads, m.writes, m.loads, m.shared, m.active, m.waiters)
	for _, v := range []string{"hit", "miss", "invalid", "unavailable", "bypass"} {
		m.reads.WithLabelValues(v)
	}
	for _, v := range []string{"stored", "ineligible", "unavailable", "bypass"} {
		m.writes.WithLabelValues(v)
	}
	for _, v := range []string{"success", "error", "saturated"} {
		m.loads.WithLabelValues(v)
	}
	return m
}

func outcomeCounter(name, help string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, []string{"outcome"})
}
