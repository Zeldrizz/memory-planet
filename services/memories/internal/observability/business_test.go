package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestCreationsAreInitializedAndHaveNoPersonalLabels(t *testing.T) {
	registry := prometheus.NewPedanticRegistry()
	metrics := NewCreations(registry)
	families, err := registry.Gather()
	if err != nil || len(families) != 4 {
		t.Fatalf("expected four initialized metrics: families=%d err=%v", len(families), err)
	}
	for _, family := range families {
		sample := family.Metric[0]
		if len(sample.Label) != 0 || sample.GetCounter().GetValue() != 0 {
			t.Fatalf("metric must start at zero without labels: %s", family.GetName())
		}
	}
	for _, resource := range []Resource{Memory, Album, Tag, Group} {
		metrics.Created(resource)
	}
	metrics.Created(Resource("user-controlled-name"))
	families, err = registry.Gather()
	if err != nil || len(families) != 4 {
		t.Fatal("unknown resource must not create another time series", err)
	}
	for _, family := range families {
		if family.Metric[0].GetCounter().GetValue() != 1 {
			t.Fatalf("unexpected counter: %s", family.GetName())
		}
	}
}
