package transport

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/media/internal/processing"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

type archiveOutputOwnerSpy struct {
	calls             atomic.Int64
	owner, id, output string
}

func (s *archiveOutputOwnerSpy) Allocate(context.Context, wire.OutputRequest) (wire.Output, error) {
	return wire.Output{}, fault.New("invalid_request")
}
func (s *archiveOutputOwnerSpy) Download(context.Context, string, string, string, int64) (processing.Content, error) {
	return processing.Content{}, fault.New("invalid_request")
}
func (s *archiveOutputOwnerSpy) Write(_ context.Context, id, output, owner string, generation, size int64, input io.Reader) (wire.Output, error) {
	s.calls.Add(1)
	body, err := io.ReadAll(input)
	if err != nil || owner != s.owner || id != s.id || output != s.output || generation != 2 || size != 3 || string(body) != "zip" {
		return wire.Output{}, fault.New("invalid_request")
	}
	return wire.Output{ID: output, Bytes: size, SHA256: strings.Repeat("a", 64), Ready: true}, nil
}

func TestArchiveOutputWriteBindsOwnerBeforeOpeningTheStreamService(t *testing.T) {
	spy := &archiveOutputOwnerSpy{owner: uuid.NewString(), id: uuid.NewString(), output: uuid.NewString()}
	ca := testkit.CA(t)
	configuration, err := identitytls.Server(ca.Issue(t, "media"))
	if err != nil {
		t.Fatal(err)
	}
	service := Server{ArchiveOutputs: spy, Streams: make(chan struct{}, 1), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	api := httptest.NewUnstartedServer(service.Handler())
	api.TLS = configuration
	api.StartTLS()
	defer api.Close()
	for _, test := range []struct {
		name, ownerQuery, role string
		status                 int
		calls                  int64
	}{
		{"valid", "&owner_id=" + spy.owner, "archives", 200, 1},
		{"missing", "", "archives", 400, 0},
		{"empty", "&owner_id=", "archives", 400, 0},
		{"duplicate", "&owner_id=" + spy.owner + "&owner_id=" + spy.owner, "archives", 400, 0},
		{"wrong-workload", "&owner_id=" + spy.owner, "web-bff", 403, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport, err := identitytls.Client(ca.Issue(t, test.role), "media")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(transport)
			defer client.CloseIdleConnections()
			request, err := http.NewRequestWithContext(t.Context(), "PUT", api.URL+"/internal/v1/archive-storage/"+spy.id+"/outputs/"+spy.output+"/content?generation=2"+test.ownerQuery, strings.NewReader("zip"))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/zip")
			before := spy.calls.Load()
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != test.status || spy.calls.Load()-before != test.calls {
				t.Fatal("archive owner or workload lost", response.StatusCode, spy.calls.Load()-before)
			}
		})
	}
}
