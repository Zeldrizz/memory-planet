package journey

import (
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

// Availability exposes durable calendar totals independently of scrape history.
// A failed ledger read fails collection; it never becomes a successful probe.
type Availability struct {
	ledger    *Ledger
	good      *prometheus.Desc
	expected  *prometheus.Desc
	yearSlots *prometheus.Desc
	success   *prometheus.Desc
	slot      *prometheus.Desc
}

func NewAvailability(ledger *Ledger) *Availability {
	return &Availability{
		ledger: ledger,
		good: prometheus.NewDesc("memoryplanet_journey_probe_good_slots_total",
			"Successful completed 15-second UTC calendar intervals persisted by the prober.",
			[]string{"scenario", "year"}, nil),
		expected: prometheus.NewDesc("memoryplanet_journey_probe_expected_slots_total",
			"All elapsed 15-second UTC calendar intervals, including unobserved intervals.",
			[]string{"scenario", "year"}, nil),
		yearSlots: prometheus.NewDesc("memoryplanet_journey_calendar_slots",
			"Total 15-second intervals in the complete UTC calendar year.",
			[]string{"year"}, nil),
		success: prometheus.NewDesc("memoryplanet_journey_probe_success",
			"Outcome of the latest recorded journey; use its slot timestamp to check freshness.",
			[]string{"scenario"}, nil),
		slot: prometheus.NewDesc("memoryplanet_journey_probe_slot_timestamp_seconds",
			"UTC start of the latest recorded 15-second journey interval.",
			[]string{"scenario"}, nil),
	}
}

func (m *Availability) Describe(out chan<- *prometheus.Desc) {
	out <- m.good
	out <- m.expected
	out <- m.yearSlots
	out <- m.success
	out <- m.slot
}

func (m *Availability) Collect(out chan<- prometheus.Metric) {
	snapshot, err := m.ledger.Snapshot()
	if err != nil {
		out <- prometheus.NewInvalidMetric(m.good, err)
		return
	}
	years := make(map[int]bool)
	for _, annual := range snapshot.Annual {
		year := strconv.Itoa(annual.Year)
		if !years[annual.Year] {
			slots := expected(annual.Year, yearStart(annual.Year+1))
			out <- prometheus.MustNewConstMetric(m.yearSlots, prometheus.GaugeValue, float64(slots), year)
			years[annual.Year] = true
		}
		labels := []string{string(annual.Scenario), year}
		out <- prometheus.MustNewConstMetric(m.good, prometheus.CounterValue, float64(annual.Good), labels...)
		out <- prometheus.MustNewConstMetric(m.expected, prometheus.CounterValue, float64(annual.Expected), labels...)
	}
	for _, latest := range snapshot.Latest {
		value := 0.0
		if latest.Success {
			value = 1
		}
		out <- prometheus.MustNewConstMetric(m.success, prometheus.GaugeValue, value, string(latest.Scenario))
		out <- prometheus.MustNewConstMetric(m.slot, prometheus.GaugeValue, float64(latest.Slot.Unix()), string(latest.Scenario))
	}
}
