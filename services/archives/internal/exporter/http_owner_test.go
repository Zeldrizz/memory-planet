package exporter

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/archives/internal/workflow"
	wire "memoryplanet/contracts/archives"
	"memoryplanet/platform/servicehttp"
)

func TestArchiveOutputWriteCarriesOwnerWithWorkflowAndGeneration(t *testing.T) {
	lease := workflow.Lease{}
	lease.ID, lease.OwnerID, lease.Generation = uuid.NewString(), uuid.NewString(), 2
	output := wire.Output{ID: uuid.NewString(), Bytes: 3, SHA256: strings.Repeat("a", 64)}
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "zip" || r.Method != "PUT" || r.URL.Path != "/internal/v1/archive-storage/"+lease.ID+"/outputs/"+output.ID+"/content" ||
			r.URL.Query().Get("owner_id") != lease.OwnerID || r.URL.Query().Get("generation") != "2" {
			t.Error("archive write lost its immutable owner reference")
		}
		result := output
		result.Ready = true
		_ = servicehttp.JSON(w, 200, result)
	}))
	defer peer.Close()
	received, err := writeOutput(t.Context(), peer.Client(), peer.URL, lease, output, strings.NewReader("zip"))
	if err != nil || !received.Ready {
		t.Fatal(received, err)
	}
}
