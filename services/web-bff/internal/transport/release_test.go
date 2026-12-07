package transport

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReleaseHeadersUseServerConfiguration(t *testing.T) {
	for _, release := range []string{"", "v2"} {
		handler := (&Server{Release: release, Instance: "web-bff-test"}).Handler()
		req := httptest.NewRequest(http.MethodGet, "/api/no-such-route", nil)
		req.Header.Set("X-Memory-Planet-Version", "untrusted")
		req.Header.Set("X-Memory-Planet-Pod", "untrusted")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)

		if got := response.Header().Get("X-Memory-Planet-Version"); got != release {
			t.Errorf("version header = %q, want %q", got, release)
		}
		wantPod := ""
		if release != "" {
			wantPod = "web-bff-test"
		}
		if got := response.Header().Get("X-Memory-Planet-Pod"); got != wantPod {
			t.Errorf("pod header = %q, want %q", got, wantPod)
		}
	}
}
