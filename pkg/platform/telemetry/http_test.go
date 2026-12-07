package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"memoryplanet/platform/correlation"
)

func TestHTTPLabelsRoutesAndPreservesStreaming(t *testing.T) {
	metrics := New()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /objects/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		_, _ = io.WriteString(w, "private body")
	})
	response := httptest.NewRecorder()
	metrics.HTTP(mux).ServeHTTP(response, httptest.NewRequest("GET", "/objects/private-id?token=secret", nil))
	if response.Code != 206 || !response.Flushed || response.Body.String() != "private body" {
		t.Fatal("stream response changed")
	}
	scrape := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(scrape, httptest.NewRequest("GET", "/metrics", nil))
	body := scrape.Body.String()
	if !strings.Contains(body, `route="GET /objects/{id}"`) || !strings.Contains(body, `status="206"`) {
		t.Fatal("bounded route or status missing")
	}
	for _, private := range []string{"private-id", "secret", "private body"} {
		if strings.Contains(body, private) {
			t.Fatal("private request data exposed")
		}
	}
}

type transportProbe struct {
	request *http.Request
	closed  bool
}

func (p *transportProbe) RoundTrip(r *http.Request) (*http.Response, error) {
	p.request = r
	return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
}
func (p *transportProbe) CloseIdleConnections() { p.closed = true }

func TestTransportPropagatesTraceWithoutMutatingRequest(t *testing.T) {
	ctx := correlation.With(context.Background(), "5e60e9a1-8d0e-4e3e-838e-e044d691c404")
	ctx, parent := Start(ctx, "")
	request := httptest.NewRequest("GET", "https://media/objects", nil).WithContext(ctx)
	request.RequestURI = ""
	request.Header.Set("baggage", "email=private")
	request.Header.Set("tracestate", "private")
	probe := &transportProbe{}
	client := &http.Client{Transport: Transport{Base: probe}}
	if _, err := client.Do(request); err != nil {
		t.Fatal(err)
	}
	if probe.request.Header.Get("X-Request-ID") != correlation.From(ctx) ||
		probe.request.Header.Get("traceparent") != TraceParent(ctx) {
		t.Fatal("trace lost in transport")
	}
	if probe.request.Header.Get("baggage") != "" || probe.request.Header.Get("tracestate") != "" {
		t.Fatal("untrusted baggage forwarded")
	}
	if request.Header.Get("baggage") == "" || request.Header.Get("traceparent") != "" {
		t.Fatal("caller request mutated")
	}
	_, child := Start(
		correlation.With(context.Background(), correlation.From(ctx)),
		probe.request.Header.Get("traceparent"),
	)
	if child.TraceID != parent.TraceID || child.Parent != parent.ID || child.ID == parent.ID {
		t.Fatal("distributed parent linkage lost")
	}
	client.CloseIdleConnections()
	if !probe.closed {
		t.Fatal("idle transport connections leaked")
	}
}

func TestTraceRejectsForeignParentAndCanonicalizesCorrelation(t *testing.T) {
	ctx := correlation.With(context.Background(), "5E60E9A1-8D0E-4E3E-838E-E044D691C404")
	_, span := Start(ctx, "00-00000000000000000000000000000001-1111111111111111-01")
	if span.TraceID != "5e60e9a18d0e4e3e838ee044d691c404" || span.Parent != "" {
		t.Fatal("foreign or noncanonical trace accepted")
	}
}
