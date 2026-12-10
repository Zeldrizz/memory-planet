package shards

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"memoryplanet/platform/database"
)

// The private fixture is produced by the real initial-release assembler.
// This case opens no SQL connection and never prints credentials on failure.
func TestPrivateReleaseCatalogues(t *testing.T) {
	filename := os.Getenv("MP_TEST_PRIVATE_RELEASE_BUNDLE")
	if filename == "" {
		t.Skip("private initial-release bundle is not selected")
	}
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal("read private bundle")
	}
	var bundle struct {
		Items []struct {
			Metadata struct {
				Name      string
				Namespace string
			}
			Data map[string]string
		}
	}
	if json.Unmarshal(raw, &bundle) != nil {
		t.Fatal("decode private bundle")
	}
	checked := 0
	for _, secret := range bundle.Items {
		migration := strings.HasSuffix(secret.Metadata.Name, "-migration")
		runtime := strings.HasSuffix(secret.Metadata.Name, "-shards")
		if secret.Metadata.Namespace != "memoryplanet-app" || (!migration && !runtime) {
			continue
		}
		catalogue, err := base64.StdEncoding.DecodeString(secret.Data["catalog.json"])
		if err != nil {
			t.Fatal("decode catalogue")
		}
		parsed, err := Parse(bytes.NewReader(catalogue))
		if err != nil {
			t.Fatalf("parse catalogue: %v", err)
		}
		caRaw := secret.Data["ca.crt"]
		if migration {
			for _, item := range bundle.Items {
				if item.Metadata.Namespace == "memoryplanet-app" && item.Metadata.Name == "postgres-ca" {
					caRaw = item.Data["ca.crt"]
				}
			}
		}
		ca, err := base64.StdEncoding.DecodeString(caRaw)
		if err != nil || len(ca) == 0 {
			t.Fatal("decode database CA")
		}
		caPath := filepath.Join(t.TempDir(), "ca.crt")
		if os.WriteFile(caPath, ca, 0600) != nil {
			t.Fatal("write test CA")
		}
		for _, endpoint := range parsed.endpoints {
			encoded, err := base64.StdEncoding.DecodeString(secret.Data[endpoint.DSNFile])
			if err != nil {
				t.Fatal("decode credential")
			}
			dsn, err := url.Parse(string(encoded))
			if err != nil {
				t.Fatal("parse credential")
			}
			query := dsn.Query()
			query.Set("sslrootcert", caPath)
			dsn.RawQuery = query.Encode()
			if migration {
				config, err := database.DedicatedConfig(dsn.String(), parsed.service, "migration")
				if err != nil {
					t.Fatalf("direct migration policy: %v", err)
				}
				if config.ConnConfig.ChannelBinding != "require" {
					t.Fatal("migration lost channel binding")
				}
			} else {
				config, err := runtimeConnectionConfiguration(dsn.String(), parsed.service, endpoint.ConnectionMode)
				if err != nil {
					t.Fatalf("pooler runtime policy: %v", err)
				}
				connection := config.ConnConfig
				if connection.ChannelBinding != "prefer" || connection.RequireAuth != "scram-sha-256" ||
					connection.TLSConfig.MinVersion != tls.VersionTLS13 || connection.TLSConfig.InsecureSkipVerify {
					t.Fatal("runtime transport policy weakened")
				}
			}
		}
		checked++
	}
	if checked != 10 {
		t.Fatalf("expected ten owner catalogues, checked %d", checked)
	}
}
