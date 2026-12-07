package identitytls_test

import (
	"crypto/tls"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"memoryplanet/platform/testkit"
)

func TestMutualTLSAndRouteAuthorization(t *testing.T) {
	ca := testkit.CA(t)
	serverTLS, err := identitytls.Server(ca.Issue(t, "memories"))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(
		identitytls.Permit(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }),
			"web-bff",
		),
	)
	server.TLS = serverTLS
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	good, err := identitytls.Client(ca.Issue(t, "web-bff"), "memories")
	if err != nil {
		t.Fatal(err)
	}
	foreignCA := testkit.CA(t)
	foreign, err := identitytls.Client(foreignCA.Issue(t, "web-bff"), "memories")
	if err != nil {
		t.Fatal(err)
	}
	// Trust the real server but present an untrusted client certificate.
	foreign.RootCAs = good.RootCAs
	wrongServer, err := identitytls.Client(ca.Issue(t, "web-bff"), "identity")
	if err != nil {
		t.Fatal(err)
	}
	forbidden, err := identitytls.Client(ca.Issue(t, "discovery"), "memories")
	if err != nil {
		t.Fatal(err)
	}
	noCertificate := good.Clone()
	noCertificate.Certificates = nil
	for _, test := range []struct {
		name   string
		config *tls.Config
		status int
	}{
		{"allowed", good, 204}, {"wrong server", wrongServer, 0}, {"untrusted client", foreign, 0}, {"missing client", noCertificate, 0}, {"route forbidden", forbidden, 403},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := servicehttp.Client(test.config)
			defer client.CloseIdleConnections()
			response, err := client.Get(server.URL)
			if test.status == 0 {
				if err == nil {
					response.Body.Close()
					t.Fatal("invalid identity accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != test.status {
				t.Fatalf("status %d", response.StatusCode)
			}
		})
	}
	if _, err := identitytls.Identity(&tls.ConnectionState{}); err == nil {
		t.Fatal("unverified certificate accepted")
	}
}

func TestEndpointRejectsCredentialsAndPlaintext(t *testing.T) {
	for _, raw := range []string{"http://identity:8080", "https://user:secret@identity", "https://identity/path", "https://identity?token=secret"} {
		if _, err := identitytls.ParseEndpoint(raw); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}

func TestRotationOverlapAndExpiredLeaf(t *testing.T) {
	oldCA, newCA := testkit.CA(t), testkit.CA(t)
	oldServer, newServer := oldCA.Issue(t, "memories"), newCA.Issue(t, "memories")
	oldClient, newClient := oldCA.Issue(t, "web-bff"), newCA.Issue(t, "web-bff")
	expiredClient := oldCA.IssueLifetime(t, "web-bff", -30*time.Second)
	oldPEM, err := os.ReadFile(oldServer.CA)
	if err != nil {
		t.Fatal(err)
	}
	newPEM, err := os.ReadFile(newServer.CA)
	if err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(t.TempDir(), "overlap.pem")
	if err := os.WriteFile(bundle, append(oldPEM, newPEM...), 0600); err != nil {
		t.Fatal(err)
	}
	// During CA rotation both trust roots precede either leaf deployment.
	oldServer.CA, newServer.CA = bundle, bundle
	oldClient.CA, newClient.CA, expiredClient.CA = bundle, bundle, bundle
	for _, serverFiles := range []identitytls.Files{oldServer, newServer} {
		serverTLS, err := identitytls.Server(serverFiles)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewUnstartedServer(
			identitytls.Permit(
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }),
				"web-bff",
			),
		)
		server.TLS = serverTLS
		server.Config.ErrorLog = log.New(io.Discard, "", 0)
		server.StartTLS()
		for _, clientFiles := range []identitytls.Files{oldClient, newClient, expiredClient} {
			config, err := identitytls.Client(clientFiles, "memories")
			if err != nil {
				t.Fatal(err)
			}
			client := servicehttp.Client(config)
			response, err := client.Get(server.URL)
			client.CloseIdleConnections()
			if clientFiles.Certificate == expiredClient.Certificate {
				if err == nil {
					response.Body.Close()
					t.Fatal("expired client accepted")
				}
			} else {
				if err != nil {
					t.Fatal("rotation overlap rejected valid peer", err)
				}
				response.Body.Close()
				if response.StatusCode != 204 {
					t.Fatal("rotation changed workload authorization")
				}
			}
		}
		server.Close()
	}
}
