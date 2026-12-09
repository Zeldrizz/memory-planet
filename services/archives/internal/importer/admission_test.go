package importer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"memoryplanet/archives/internal/workflow"
	identity "memoryplanet/contracts/identity"
	"memoryplanet/contracts/uploads"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/servicehttp"
)

type admissionRepository struct {
	Repository
	record            workflow.Record
	reads, admitAfter int
}

func (r *admissionRepository) BeginImport(
	context.Context,
	workflow.Command,
	uploads.Input,
	identity.AccountStatus,
) (workflow.Record, error) {
	return r.record, nil
}
func (r *admissionRepository) Workflow(context.Context, workflow.Reference) (workflow.Record, error) {
	r.reads++
	r.record.Admitted = r.reads == r.admitAfter
	return r.record, nil
}

func (r *admissionRepository) ImportStatus(
	context.Context,
	identity.AccountStatus,
	string,
) (json.RawMessage, error) {
	return json.RawMessage(`{"id":"workflow","state":"UPLOADING"}`), nil
}

type admissionIdentity struct{}

func (admissionIdentity) Status(context.Context, string) (identity.AccountStatus, error) {
	return identity.AccountStatus{}, nil
}

type admissionTransport func(*http.Request) (*http.Response, error)

func (f admissionTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestImportAdmissionObservesWorkerAndLastSynchronousStep(t *testing.T) {
	for _, advanced := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			// A competing worker can hold the lease across more polls than the API's
			// synchronous step budget. A successful final local step must also be read.
			reads := 6
			if advanced {
				reads = 4
			}
			repo := &admissionRepository{admitAfter: reads}
			repo.record.ID = "workflow"
			calls := 0
			client := &http.Client{
				Transport: admissionTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					if r.Method != http.MethodPost ||
						r.URL.Path != "/internal/v1/archive-storage/workflow/import-upload" {
						t.Fatalf("unexpected media request: %s %s", r.Method, r.URL.Path)
					}
					return &http.Response{
						StatusCode: 200,
						Body:       io.NopCloser(strings.NewReader(`{"upload_id":"upload","state":"OPEN"}`)),
						Header:     make(http.Header),
					}, nil
				}),
			}
			service := Service{
				Repository: repo,
				Identity:   admissionIdentity{},
				Media:      servicehttp.RPC{HTTP: client, Endpoint: "https://media.test"},
			}
			out, err := service.Create(
				context.Background(),
				workflow.Command{},
				uploads.Input{},
				func(context.Context, workflow.Reference) (bool, error) { return advanced, nil },
			)
			if err != nil || out.Upload.ID != "upload" || repo.reads != reads || calls != 1 ||
				!json.Valid(out.Import) {
				t.Fatalf("admission result: %#v, %v; reads=%d, calls=%d", out, err, repo.reads, calls)
			}
		})
	}
}

func TestImportAdmissionLeaseWaitIsBoundedAndCancelable(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			repo := &admissionRepository{admitAfter: -1}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if cancelEarly {
				cancel()
			}
			started := time.Now()
			_, err := (Service{Repository: repo, Identity: admissionIdentity{}}).Create(
				ctx,
				workflow.Command{},
				uploads.Input{},
				func(context.Context, workflow.Reference) (bool, error) { return false, nil },
			)
			expected := context.DeadlineExceeded
			if cancelEarly {
				expected = context.Canceled
			}
			if fault.Code(err) != "dependency_unavailable" || !errors.Is(err, expected) {
				t.Fatalf("cancellation not preserved: %v", err)
			}
			if time.Since(started) > 5*time.Second || repo.reads > 50 {
				t.Fatal("unbounded admission polling")
			}
		})
	}
}
