package economy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/economy"
	privacy "memoryplanet/contracts/privacy"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type receiptRepository struct {
	admission    wire.Admission
	lookupError  error
	acknowledged []wire.Receipt
}

func (r *receiptRepository) EconomyCommand(context.Context, string) (wire.Admission, error) {
	return r.admission, nil
}
func (r *receiptRepository) EconomyCommandReceipt(context.Context, string, string) (wire.Receipt, error) {
	return wire.Receipt{}, r.lookupError
}
func (r *receiptRepository) AcknowledgeEconomyCommand(_ context.Context, v wire.Receipt) error {
	r.acknowledged = append(r.acknowledged, v)
	return nil
}

type receiptTransport func(*http.Request) (*http.Response, error)

func (f receiptTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCoordinatorRecoversHistoricalReceiptsWithoutApplyingTheCommand(t *testing.T) {
	for _, test := range []struct {
		name         string
		lookup       error
		missing      bool
		method, path string
		calls, acks  int
	}{
		{"pending", fault.New("resource_not_found"), false, "PUT", "/internal/v1/economy-commands/", 1, 1},
		{"historical", fault.Wrap("dependency_unavailable", ErrReceiptRecoveryRequired), false, "GET", "/internal/v1/economy-command-receipts/", 1, 1},
		{"historical_missing", fault.Wrap("dependency_unavailable", ErrReceiptRecoveryRequired), true, "GET", "/internal/v1/economy-command-receipts/", 1, 0},
		{"settled", nil, false, "", "", 0, 0},
		{"database_unavailable", fault.New("dependency_unavailable"), false, "", "", 0, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			admission := wire.Admission{ID: uuid.NewString()}
			admission.Fence.OwnerID = uuid.NewString()
			raw, _ := json.Marshal(admission)
			receipt := wire.Receipt{ID: admission.ID, AdmissionHash: privacy.HexHash(raw)}
			repository := &receiptRepository{admission: admission, lookupError: test.lookup}
			calls := 0
			client := &http.Client{Transport: receiptTransport(func(request *http.Request) (*http.Response, error) {
				calls++
				if request.Method != test.method || request.URL.Path != test.path+admission.ID || request.URL.RawQuery != "owner_id="+admission.Fence.OwnerID {
					t.Fatal("wrong receipt recovery request", request.Method, request.URL)
				}
				status, body := 200, ""
				if test.missing {
					status, body = 404, `{"code":"resource_not_found"}`
				} else {
					encoded, _ := json.Marshal(receipt)
					body = string(encoded)
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header), Request: request}, nil
			})}
			err := (Coordinator{Repository: repository, Media: servicehttp.RPC{HTTP: client, Endpoint: "https://media.internal"}}).Once(t.Context(), admission.ID)
			if calls != test.calls || len(repository.acknowledged) != test.acks {
				t.Fatal("unexpected physical calls/ACK", calls, repository.acknowledged, err)
			}
			if test.missing && fault.Code(err) != "resource_not_found" {
				t.Fatal(err)
			}
			if test.acks == 1 && (err != nil || repository.acknowledged[0] != receipt) {
				t.Fatal(err)
			}
		})
	}
}
