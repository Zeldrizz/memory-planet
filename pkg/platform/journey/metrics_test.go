package journey

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestAvailabilityMetricsKeepStableLabelsAndNoFabricatedSuccess(t *testing.T) {
	now := yearStart(2026).Add(2 * Interval)
	l, _ := testLedger(t, &now)
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(NewAvailability(l))
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 3 {
		t.Fatal("no observation must not fabricate a success or timestamp gauge", len(families))
	}
	for _, family := range families {
		if family.GetName() == "memoryplanet_journey_calendar_slots" {
			if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != 2102400 {
				t.Fatal("wrong capacity for a normal UTC year")
			}
			continue
		}
		if len(family.Metric) != 6 {
			t.Fatal("annual zeroes must exist for all six scenarios")
		}
		for _, metric := range family.Metric {
			if len(metric.Label) != 2 {
				t.Fatal("unexpected label cardinality")
			}
			want := 0.0
			if family.GetName() == "memoryplanet_journey_probe_expected_slots_total" {
				want = 2
			}
			if metric.GetCounter().GetValue() != want {
				t.Fatal(family.GetName(), metric.GetCounter().GetValue(), want)
			}
		}
	}
	now = yearStart(2026).Add(2*Interval + time.Second)
	if err := l.Record(Globe, SlotStart(now), now, true); err != nil {
		t.Fatal(err)
	}
	families, err = registry.Gather()
	if err != nil || len(families) != 5 {
		t.Fatal("latest result and its exact interval were not exported", err)
	}
	for _, family := range families {
		if family.GetName() == "memoryplanet_journey_probe_success" &&
			(len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != 1) {
			t.Fatal("wrong latest outcome")
		}
		if family.GetName() == "memoryplanet_journey_probe_slot_timestamp_seconds" &&
			family.Metric[0].GetGauge().GetValue() != float64(SlotStart(now).Unix()) {
			t.Fatal("the gauge does not identify its actual interval")
		}
	}
	now = yearStart(2028).Add(Interval)
	families, err = registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "memoryplanet_journey_calendar_slots" {
			continue
		}
		found := false
		for _, metric := range family.Metric {
			if len(metric.Label) != 1 || metric.Label[0].GetName() != "year" {
				t.Fatal("calendar capacity must have only the year label")
			}
			if metric.Label[0].GetValue() == "2028" && metric.GetGauge().GetValue() == 2108160 {
				found = true
			}
		}
		if !found {
			t.Fatal("wrong capacity for a leap UTC year")
		}
	}
	_ = l.Close()
	if _, err = registry.Gather(); err == nil {
		t.Fatal("unreadable history must fail collection")
	}
}
