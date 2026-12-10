package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/identitytls"
)

type readyAssetFunc func(context.Context, string, wire.ReadyRequest) (wire.ReadyAsset, error)

func (f readyAssetFunc) Read(ctx context.Context, id string, in wire.ReadyRequest) (wire.ReadyAsset, error) {
	return f(ctx, id, in)
}

// Transport unit test: verified chains are supplied at the middleware boundary.
// TLS handshakes and workload certificates have separate native fixture tests.
func TestReadyRoutePermitsOnlyMemoriesWorkload(t *testing.T) {
	asset := uuid.NewString()
	input := wire.ReadyRequest{OwnerID: uuid.NewString(), MemoryID: uuid.NewString(), Generation: 2, RecoveryEpoch: uuid.NewString()}
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"memories", "media", "web-bff", "unverified", "no-tls"} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			server := Server{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), ReadyAssets: readyAssetFunc(func(_ context.Context, id string, in wire.ReadyRequest) (wire.ReadyAsset, error) {
				calls++
				if id != asset || in != input {
					t.Error("ready route changed request")
				}
				return wire.ReadyAsset{AssetID: id, Generation: 2, Revision: 3}, nil
			})}
			mux := http.NewServeMux()
			server.readyAssetRoutes(mux)
			request := httptest.NewRequest("POST", "https://media/internal/v1/assets/"+asset+"/ready", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			uri, _ := url.Parse(identitytls.URI(name))
			request.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
			if name == "unverified" {
				request.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{{URIs: []*url.URL{uri}}}}
			}
			if name == "no-tls" {
				request.TLS = nil
			}
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if name == "memories" {
				if response.Code != 200 || calls != 1 {
					t.Fatal(response.Code, calls)
				}
			} else if response.Code != 403 || calls != 0 {
				t.Fatal("wrong workload read descriptor", response.Code, calls)
			}
		})
	}
}
