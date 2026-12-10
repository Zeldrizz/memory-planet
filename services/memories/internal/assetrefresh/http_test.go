package assetrefresh

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestReadyHTTPKeepsOneBoundedMetadataAttempt(t *testing.T) {
	for _, budget := range []time.Duration{0, time.Second, 75 * time.Millisecond} {
		t.Run(budget.String(), func(t *testing.T) {
			job, fence, result, _ := refreshFixture(t)
			calls := 0
			transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				deadline, ok := r.Context().Deadline()
				maximum := 250 * time.Millisecond
				if budget > 0 && budget < maximum {
					maximum = budget
				}
				if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > maximum {
					t.Error("ready read lost the shared deadline")
				}
				if r.Method != http.MethodPost || r.URL.Path != "/internal/v1/assets/"+fence.AssetID+"/ready" || r.Header.Get("Authorization") != "" {
					t.Error("incorrect service metadata request")
				}
				var in wire.ReadyRequest
				if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.OwnerID != job.OwnerID || in.MemoryID != fence.MemoryID || in.Generation != fence.AssetGeneration {
					t.Error("ready read lost scope", in, err)
				}
				body, err := json.Marshal(result)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(body))), Header: make(http.Header)}, nil
			})
			client := HTTPMedia{RPC: servicehttp.RPC{HTTP: &http.Client{Transport: transport}, Endpoint: "https://media.invalid", Budget: budget}}
			out, err := client.Read(t.Context(), fence.AssetID, wire.ReadyRequest{OwnerID: job.OwnerID, MemoryID: fence.MemoryID, Generation: fence.AssetGeneration, RecoveryEpoch: fence.RecoveryEpoch})
			if err != nil || out.AssetID != fence.AssetID || calls != 1 {
				t.Fatal(out, err, calls)
			}
		})
	}
}

func TestReadyHTTPRejectsOversizedDescriptorWithoutRetry(t *testing.T) {
	job, fence, _, _ := refreshFixture(t)
	calls := 0
	client := HTTPMedia{RPC: servicehttp.RPC{
		Endpoint: "https://media.invalid", MaxResponse: 4 << 20,
		HTTP: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(strings.Repeat(" ", 64<<10) + "{}")), Header: make(http.Header)}, nil
		})},
	}}
	_, err := client.Read(t.Context(), fence.AssetID, wire.ReadyRequest{OwnerID: job.OwnerID, MemoryID: fence.MemoryID, Generation: fence.AssetGeneration, RecoveryEpoch: fence.RecoveryEpoch})
	if fault.Code(err) != "dependency_unavailable" || calls != 1 {
		t.Fatal("unbounded response or hidden retry", err, calls)
	}
}
