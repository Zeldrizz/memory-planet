package runner

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/journey-prober/internal/pending"
	"memoryplanet/platform/journey"
)

func metric(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, sample := range family.Metric {
			match := true
			for key, want := range labels {
				found := false
				for _, label := range sample.Label {
					if label.GetName() == key && label.GetValue() == want {
						found = true
					}
				}
				match = match && found
			}
			if match {
				if sample.Counter != nil {
					return sample.GetCounter().GetValue()
				}
				if sample.Gauge != nil {
					return sample.GetGauge().GetValue()
				}
				if sample.Histogram != nil {
					return float64(sample.GetHistogram().GetSampleCount())
				}
			}
		}
	}
	return 0
}
func TestMetricsCountRealExecutionsAndSuccessfulLatencyOnly(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewMetrics(registry)
	m.Observe(journey.Card, pending.Outcome{Measured: true, Elapsed: time.Millisecond, StatusPolls: 1}, true)
	m.Observe(journey.Card, pending.Outcome{Measured: true, Elapsed: time.Second, StatusPolls: 2}, false)
	m.Observe(journey.Card, pending.Outcome{}, false)
	labels := map[string]string{"scenario": "S2C"}
	if metric(t, registry, "memoryplanet_journey_seconds", labels) != 1 || metric(t, registry, "memoryplanet_journey_status_polls_total", labels) != 3 || metric(t, registry, "memoryplanet_journey_preparation_failures_total", labels) != 1 {
		t.Fatal("failed or unstarted action became successful latency")
	}
	for _, outcome := range []string{"success", "failure"} {
		if metric(t, registry, "memoryplanet_journey_actions_total", map[string]string{"scenario": "S2C", "outcome": outcome}) != 1 {
			t.Fatal("incorrect execution counter")
		}
	}
}
func TestNextSlotUsesUTCAndNeverBackfillsPartialStartup(t *testing.T) {
	now := time.Date(2028, 12, 31, 23, 59, 59, 999, time.FixedZone("local", 3*3600))
	expected := time.Date(2028, 12, 31, 21, 0, 0, 0, time.UTC)
	if got := NextSlot(now); !got.Equal(expected) || !got.After(now) {
		t.Fatal(got)
	}
	exact := journey.SlotStart(now)
	if !NextSlot(exact).Equal(exact.Add(journey.Interval)) {
		t.Fatal("claimed partial startup slot")
	}
}

type fakeMutations struct {
	p        *pending.Plan
	released bool
}

func (f *fakeMutations) Run(context.Context, journey.Scenario, time.Time) (pending.Outcome, error) {
	panic("recovery must not run a new action")
}
func (f *fakeMutations) Pending(journey.Scenario) (*pending.Plan, error) { return f.p, nil }
func (f *fakeMutations) Reconcile(context.Context, journey.Scenario) (*pending.Plan, error) {
	f.p.Closed = true
	return f.p, nil
}
func (f *fakeMutations) Release(pending.Plan) error { f.released = true; f.p = nil; return nil }

func TestRecoveryConsumesOnceWithoutRecountingAnExecution(t *testing.T) {
	calendar, err := journey.Open(filepath.Join(t.TempDir(), "annual.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer calendar.Close()
	now := time.Now().UTC()
	slot := journey.SlotStart(now)
	f := &fakeMutations{p: &pending.Plan{Scenario: journey.Publish, Slot: slot, Created: slot, Outcome: &pending.Outcome{Measured: true, Success: true, Elapsed: time.Millisecond, Finished: now}}}
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(registry)
	r := Runner{Calendar: calendar, Mutations: f, Metrics: metrics, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if ready, err := r.recover(t.Context(), journey.Publish); err != nil || !ready || !f.released {
		t.Fatal("saved result not consumed before release", err)
	}
	snapshot, err := calendar.Snapshot()
	if err != nil || len(snapshot.Latest) != 1 || !snapshot.Latest[0].Success {
		t.Fatal("lost recovered result", err)
	}
	if metric(t, registry, "memoryplanet_journey_actions_total", map[string]string{"scenario": "S3", "outcome": "success"}) != 0 {
		t.Fatal("recounted a prior process execution")
	}
	// A previously stored failure remains authoritative; a recovered alternative
	// must not upgrade the same slot and improve its historical availability.
	old := pending.Plan{Scenario: journey.Upload, Slot: slot, Created: slot, Outcome: &pending.Outcome{Success: true, Measured: true, Finished: now}}
	if err = calendar.Record(journey.Upload, slot, now, false); err != nil {
		t.Fatal(err)
	}
	if err = r.consume(&old); err != nil {
		t.Fatal(err)
	}
	snapshot, _ = calendar.Snapshot()
	for _, last := range snapshot.Latest {
		if last.Scenario == journey.Upload && last.Success {
			t.Fatal("recovery upgraded a durable failure")
		}
	}
}

type brokenCalendar struct{}

func (brokenCalendar) Snapshot() (journey.Snapshot, error) {
	return journey.Snapshot{}, errors.New("disk unavailable")
}
func (brokenCalendar) Record(journey.Scenario, time.Time, time.Time, bool) error {
	return errors.New("disk unavailable")
}
func TestFailedCalendarConsumptionDoesNotDiscardIntent(t *testing.T) {
	now := time.Now().UTC()
	f := &fakeMutations{p: &pending.Plan{Scenario: journey.Publish, Slot: journey.SlotStart(now), Created: now, Outcome: &pending.Outcome{Finished: now}}}
	registry := prometheus.NewRegistry()
	r := Runner{Calendar: brokenCalendar{}, Mutations: f, Metrics: NewMetrics(registry)}
	if _, err := r.recover(t.Context(), journey.Publish); err == nil || f.released {
		t.Fatal("discarded intent after failed accounting")
	}
}
