package transport

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

type closingMediaWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
	fail   bool
}

func (w *closingMediaWriter) Write(body []byte) (int, error) {
	if w.fail {
		return 0, io.ErrClosedPipe
	}
	n, err := w.ResponseRecorder.Write(body)
	w.cancel()
	return n, err
}

func streamOutcomeCount(t *testing.T, registry *prometheus.Registry, outcome string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "memoryplanet_bff_media_streams_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "outcome" && label.GetValue() == outcome {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

func TestMediaStreamMetricsDistinguishServerFailureAndClientCancellation(t *testing.T) {
	cases := []struct {
		name, outcome                   string
		truncated, canceled, downstream bool
	}{
		{name: "completed", outcome: "completed"},
		{name: "truncated upstream after 200", outcome: "upstream_error", truncated: true},
		{name: "user closes video", outcome: "client_closed", canceled: true},
		{name: "client cannot receive body", outcome: "client_closed", downstream: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			server := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
				if owner != "media" {
					t.Error("unexpected dependency")
					return
				}
				length := "3"
				if test.truncated || test.canceled {
					length = "10"
				}
				w.Header().Set("Content-Length", length)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				if test.canceled {
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				}
			})
			registry := prometheus.NewRegistry()
			server.Metrics = registry
			handler := server.Handler()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := httptest.NewRequest(http.MethodGet, "/api/v1/media/"+actorID+"/original", nil).WithContext(ctx)
			request.AddCookie(&http.Cookie{Name: "mp_session", Value: "browser-secret"})
			recorder := httptest.NewRecorder()
			var writer http.ResponseWriter = recorder
			if test.canceled || test.downstream {
				writer = &closingMediaWriter{ResponseRecorder: recorder, cancel: cancel, fail: test.downstream}
			}
			handler.ServeHTTP(writer, request)
			if recorder.Code != http.StatusOK {
				t.Fatalf("HTTP status %d", recorder.Code)
			}
			for _, outcome := range []string{"completed", "upstream_error", "client_closed"} {
				want := 0.0
				if outcome == test.outcome {
					want = 1
				}
				if got := streamOutcomeCount(t, registry, outcome); got != want {
					t.Fatalf("%s = %v; want %v", outcome, got, want)
				}
			}
		})
	}
}

func TestRangeErrorBodyIsPreservedWithoutCountingMediaDelivery(t *testing.T) {
	server := facade(t, func(owner string, w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes */10")
		w.Header().Set("Content-Length", "14")
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		_, _ = w.Write([]byte("range rejected"))
	})
	registry := prometheus.NewRegistry()
	server.Metrics = registry
	handler := server.Handler()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/media/"+actorID+"/original", nil)
	request.AddCookie(&http.Cookie{Name: "mp_session", Value: "browser-secret"})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusRequestedRangeNotSatisfiable || recorder.Body.String() != "range rejected" {
		t.Fatalf("range response changed: %d %q", recorder.Code, recorder.Body.String())
	}
	for _, outcome := range []string{"completed", "upstream_error", "client_closed"} {
		if streamOutcomeCount(t, registry, outcome) != 0 {
			t.Fatalf("range rejection incorrectly counted as %s", outcome)
		}
	}
}
