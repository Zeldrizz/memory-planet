package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type quotaSubmission struct{ out wire.QuotaSubmission }

func (q quotaSubmission) Apply(context.Context, wire.CommandReference) (wire.QuotaSubmission, error) {
	return q.out, nil
}
func TestQuotaTransportAcknowledgesOnlyValidDurableResults(t *testing.T) {
	ca := testkit.CA(t)
	ref := wire.CommandReference{ActorID: uuid.NewString(), ID: uuid.NewString(), BindingHash: bytes.Repeat([]byte{9}, 32)}
	previous, limit := int64(1), int64(2)
	receipt := wire.Receipt{CommandID: ref.ID, BindingHash: ref.BindingHash, PreviousLimitBytes: &previous, LimitBytes: &limit}
	for _, scenario := range []struct {
		name   string
		out    wire.QuotaSubmission
		status int
	}{
		{"pending", wire.AcceptedQuota(ref), http.StatusAccepted},
		{"complete", wire.CompletedQuota(ref, receipt), http.StatusOK},
		{"missing-binding", wire.QuotaSubmission{}, http.StatusServiceUnavailable},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			api := httptest.NewUnstartedServer((Server{QuotaCommands: quotaSubmission{out: scenario.out}, Logger: slog.New(slog.NewJSONHandler(io.Discard, nil))}).Handler())
			var err error
			api.TLS, err = identitytls.Server(ca.Issue(t, "media"))
			if err != nil {
				t.Fatal(err)
			}
			api.StartTLS()
			t.Cleanup(api.Close)
			transport, err := identitytls.Client(ca.Issue(t, "identity"), "media")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(transport)
			t.Cleanup(client.CloseIdleConnections)
			raw, _ := json.Marshal(ref)
			request, err := http.NewRequestWithContext(t.Context(), "POST", api.URL+"/internal/v1/admin/quota-commands", bytes.NewReader(raw))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/json")
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != scenario.status || response.Header.Get("Cache-Control") != "no-store" {
				t.Fatal(response.StatusCode, response.Header)
			}
		})
	}
}
