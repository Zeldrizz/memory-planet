package transport

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"memoryplanet/platform/fault"
	"memoryplanet/web-bff/internal/config"
)

func TestSLIDemoFailuresReachExistingMetrics(t *testing.T) {
	s := facade(t, func(_ string, w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id":"` + actorID + `"}`))
	})

	s.Config.SLIDemo = config.SLIDemo{Enabled: true, FailureEvery: 2}
	registry := prometheus.NewRegistry()
	s.Metrics = registry
	handler := s.Handler()

	for _, status := range []int{200, 503, 200, 503} {
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/memories/"+actorID, nil)
		request.AddCookie(&http.Cookie{Name: "mp_session", Value: "browser-secret"})
		handler.ServeHTTP(response, request)
		requireStatus(t, response, status)
	}
	metrics, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]float64{}
	for _, family := range metrics {
		if family.GetName() != "memoryplanet_bff_requests_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "status" {
					counts[label.GetValue()] = metric.Counter.GetValue()
				}
			}
		}
	}
	if counts["200"] != 2 || counts["503"] != 2 {
		t.Fatalf("demo bypassed public request metrics: %v", counts)
	}
}

func TestSLIDemoOnlyAffectsSelectedRoute(t *testing.T) {
	demo := sliDemo{config: config.SLIDemo{Enabled: true, FailureEvery: 1, Delay: 5 * time.Second}}
	for _, route := range []Route{
		{Method: "GET", Path: "/health/ready"},
		{Method: "GET", Path: "/api/v1/map/config"},
		{Method: "GET", Path: "/api/v1/map/cities"},
		{Method: "POST", Path: "/api/v1/memories"},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		request := httptest.NewRequest(route.Method, route.Path, nil).WithContext(ctx)
		if err := demo.apply(request, route); err != nil {
			t.Fatalf("unrelated route affected: %s: %v", route.Path, err)
		}
	}
	if demo.calls.Load() != 0 {
		t.Fatal("unrelated requests advanced the failure sequence")
	}
}

func TestSLIDemoDisabledAndCancellableDelay(t *testing.T) {
	route := Route{Method: "GET", Path: "/api/v1/memories/{id}"}
	request := httptest.NewRequest(http.MethodGet, route.Path, nil)
	disabled := sliDemo{}
	if err := disabled.apply(request, route); err != nil {
		t.Fatal(err)
	}

	delayed := sliDemo{config: config.SLIDemo{Enabled: true, Delay: 20 * time.Millisecond}}
	start := time.Now()
	if err := delayed.apply(request, route); err != nil || time.Since(start) < 20*time.Millisecond {
		t.Fatal("configured delay was not applied", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	delayed.config.Delay = 5 * time.Second
	start = time.Now()
	err := delayed.apply(request.WithContext(ctx), route)
	if !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
		t.Fatal("request cancellation did not interrupt delay", err)
	}
}

func TestSLIDemoFailureSequenceIsConcurrentSafe(t *testing.T) {
	demo := sliDemo{config: config.SLIDemo{Enabled: true, FailureEvery: 2}}
	var failed atomic.Int64
	var workers sync.WaitGroup
	for range 100 {
		workers.Go(func() {
			route := Route{Method: "GET", Path: "/api/v1/memories/{id}"}
			err := demo.apply(httptest.NewRequest(http.MethodGet, route.Path, nil), route)
			if fault.Code(err) == "dependency_unavailable" {
				failed.Add(1)
			}
		})
	}
	workers.Wait()
	if failed.Load() != 50 {
		t.Fatalf("failure sequence lost requests: %d", failed.Load())
	}
}
