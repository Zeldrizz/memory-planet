package runner

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/platform/journey"
)

type Metrics struct {
	actions     *prometheus.CounterVec
	latency     *prometheus.HistogramVec
	preparation *prometheus.CounterVec
	polls       *prometheus.CounterVec
	blocked     *prometheus.CounterVec
	active      *prometheus.GaugeVec
	age         *prometheus.GaugeVec
}

func NewMetrics(registry *prometheus.Registry) *Metrics {
	m := &Metrics{
		actions:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "memoryplanet_journey_actions_total", Help: "Actual measured journey executions; recovered results are not counted again."}, []string{"scenario", "outcome"}),
		latency:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "memoryplanet_journey_seconds", Help: "Whole successful action duration, excluding authentication, fixture preparation and cleanup.", Buckets: []float64{.1, .15, .3, .35, .4, .7, .8, .9, 1.5, 2.5, 4.5, 8, 12, 15}}, []string{"scenario"}),
		preparation: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "memoryplanet_journey_preparation_failures_total", Help: "Intervals whose action could not start because authentication or preparation failed."}, []string{"scenario"}),
		polls:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "memoryplanet_journey_status_polls_total", Help: "Actual asynchronous status reads inside measured actions."}, []string{"scenario"}),
		blocked:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "memoryplanet_journey_blocked_intervals_total", Help: "Intervals blocked by unfinished mutation work."}, []string{"scenario"}),
		active:      prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "memoryplanet_journey_cleanup_pending", Help: "One outstanding mutation plan remains until cleanup and calendar consumption."}, []string{"scenario"}),
		age:         prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "memoryplanet_journey_cleanup_age_seconds", Help: "Age of the outstanding mutation intent; zero when no intent remains."}, []string{"scenario"}),
	}
	registry.MustRegister(m.actions, m.latency, m.preparation, m.polls, m.blocked, m.active, m.age)
	for _, which := range journey.Scenarios() {
		label := string(which)
		for _, outcome := range []string{"success", "failure"} {
			m.actions.WithLabelValues(label, outcome).Add(0)
		}
		m.preparation.WithLabelValues(label).Add(0)
		m.polls.WithLabelValues(label).Add(0)
		m.blocked.WithLabelValues(label).Add(0)
		if pending.ValidScenario(which) {
			m.active.WithLabelValues(label).Set(0)
			m.age.WithLabelValues(label).Set(0)
		}
	}
	return m
}
func (m *Metrics) Observe(which journey.Scenario, out pending.Outcome, success bool) {
	if !out.Measured {
		if !success {
			m.preparation.WithLabelValues(string(which)).Inc()
		}
		return
	}
	outcome := "failure"
	if success {
		outcome = "success"
	}
	m.actions.WithLabelValues(string(which), outcome).Inc()
	m.polls.WithLabelValues(string(which)).Add(float64(out.StatusPolls))
	if success {
		m.latency.WithLabelValues(string(which)).Observe(out.Elapsed.Seconds())
	}
}
func (m *Metrics) Pending(which journey.Scenario, p *pending.Plan, now time.Time) {
	value, age := 0., 0.
	if p != nil {
		value = 1
		age = max(0, now.Sub(p.Created).Seconds())
	}
	m.active.WithLabelValues(string(which)).Set(value)
	m.age.WithLabelValues(string(which)).Set(age)
}
