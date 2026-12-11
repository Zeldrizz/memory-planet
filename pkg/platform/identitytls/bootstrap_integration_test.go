package identitytls_test

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

func TestDeploymentBootstrapIdentitiesAndKeys(t *testing.T) {
	state := os.Getenv("MP_TEST_BOOTSTRAP_DIR")
	if state == "" {
		t.Skip("private deployment bootstrap state was not selected")
	}
	files := func(name string) identitytls.Files {
		return identitytls.Files{
			Certificate: filepath.Join(state, "certificates", name+"-tls", "tls.crt"),
			Key:         filepath.Join(state, "certificates", name+"-tls", "tls.key"),
			CA:          filepath.Join(state, "authority", "ca.crt"),
		}
	}
	serverTLS, err := identitytls.Server(files("memories"))
	if err != nil {
		t.Fatal("generated server identity is invalid", err)
	}
	server := httptest.NewUnstartedServer(identitytls.Permit(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), "web-bff"))
	server.TLS = serverTLS
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	for _, name := range []string{"web-bff", "discovery"} {
		config, err := identitytls.Client(files(name), "memories")
		if err != nil {
			t.Fatal("generated client identity is invalid", err)
		}
		client := servicehttp.Client(config)
		response, err := client.Get(server.URL)
		client.CloseIdleConnections()
		if err != nil {
			t.Fatal("generated certificate failed real mTLS", err)
		}
		response.Body.Close()
		want := http.StatusNoContent
		if name == "discovery" {
			want = http.StatusForbidden
		}
		if response.StatusCode != want {
			t.Fatal("generated workload identity bypassed route authorization")
		}
	}
	if foreign := os.Getenv("MP_TEST_BOOTSTRAP_FOREIGN_DIR"); foreign != "" {
		t.Run("separate environment authority", func(t *testing.T) {
			other := identitytls.Files{
				Certificate: filepath.Join(foreign, "certificates/web-bff-tls/tls.crt"),
				Key:         filepath.Join(foreign, "certificates/web-bff-tls/tls.key"),
				CA:          filepath.Join(foreign, "authority/ca.crt"),
			}
			clientTLS, err := identitytls.Client(other, "memories")
			if err != nil {
				t.Fatal(err)
			}
			trustedServer, err := identitytls.Client(files("web-bff"), "memories")
			if err != nil {
				t.Fatal(err)
			}
			// Trust the actual server while presenting the other environment's
			// client leaf; the server must independently reject that authority.
			clientTLS.RootCAs = trustedServer.RootCAs
			client := servicehttp.Client(clientTLS)
			defer client.CloseIdleConnections()
			response, err := client.Get(server.URL)
			if err == nil {
				response.Body.Close()
				t.Fatal("an identity from another environment was accepted")
			}
		})
	}
	var bundle struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Data map[string][]byte `json:"data"`
		} `json:"items"`
	}
	raw, err := os.ReadFile(filepath.Join(state, "secrets.json"))
	if err != nil || json.Unmarshal(raw, &bundle) != nil {
		t.Fatal("deployment Secret bundle unavailable")
	}
	keys := map[string]map[string]securetoken.Keyring{}
	for _, item := range bundle.Items {
		if value, ok := item.Data["cursor.json"]; ok {
			var cursor securetoken.Keyring
			if json.Unmarshal(value, &cursor) != nil {
				t.Fatal("generated BFF cursor keyring is invalid")
			}
			if _, err := cursor.Key(cursor.Current); err != nil {
				t.Fatal(err)
			}
		}
		if value, ok := item.Data["keys.json"]; ok {
			var rings map[string]securetoken.Keyring
			if json.Unmarshal(value, &rings) != nil {
				t.Fatal("generated keyring is not valid Go JSON")
			}
			for _, ring := range rings {
				if _, err := ring.Key(ring.Current); err != nil {
					t.Fatal("generated AES key is invalid", err)
				}
			}
			keys[item.Metadata.Name] = rings
		}
	}
	writer := keys["identity-keys"]["journal"]
	sealed, err := writer.Seal([]byte("privacy restriction"), "journal/v1")
	if err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{"memories-keys", "media-keys"} {
		plain, err := keys[owner]["journal"].Open(writer.Current, sealed, "journal/v1")
		if err != nil || string(plain) != "privacy restriction" {
			t.Fatal("journal keys disagree across service owners")
		}
		if _, err := keys[owner]["journal"].Open(writer.Current, sealed, "another-purpose"); err == nil {
			t.Fatal("purpose isolation was lost")
		}
	}
}
