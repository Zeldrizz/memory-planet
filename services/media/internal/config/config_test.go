package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"memoryplanet/platform/securetoken"
)

func runtimeEnvironment(t *testing.T) {
	t.Helper()
	for key, value := range map[string]string{
		"MP_RECOVERY_EPOCH": uuid.NewString(), "MP_LISTEN": "127.0.0.1:8443",
		"MP_DATABASE_URL": "", "MP_SHARD_CATALOG_FILE": "/run/catalogue/media.json",
		"MP_DATABASE_MAX_CONNS_PER_SHARD": "", "MP_MAX_FILE_BYTES": "",
		"MP_IDENTITY_URL": "https://identity:8443", "MP_MEMORIES_URL": "https://memories:8443",
		"MP_ARCHIVES_URL": "https://archives:8443", "MP_JOURNAL_URL": "https://privacy-journal:8443",
		"MP_S3_REGION": "fixture", "MP_S3_ENDPOINT": "https://s3.example.test",
		"MP_S3_PUBLIC_ENDPOINT": "https://s3.example.test", "MP_S3_BUCKET": "media",
		"MP_S3_ACCESS_KEY": "fixture-only", "MP_S3_SECRET_KEY": "fixture-only",
	} {
		t.Setenv(key, value)
	}
	path := filepath.Join(t.TempDir(), "keys.json")
	raw, err := json.Marshal(Keys{Journal: securetoken.Keyring{Current: "fixture", Keys: map[string][]byte{"fixture": bytes.Repeat([]byte{1}, 32)}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MP_KEYS_FILE", path)
}

func TestRuntimeRequiresCatalogueWithoutDefaultDatabase(t *testing.T) {
	runtimeEnvironment(t)
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ name, key, value string }{
		{"missing_catalogue", "MP_SHARD_CATALOG_FILE", ""},
		{"legacy_single_database", "MP_DATABASE_URL", "postgresql://runtime@localhost/media"},
		{"nil_epoch", "MP_RECOVERY_EPOCH", "00000000-0000-0000-0000-000000000000"},
		{"zero_pool", "MP_DATABASE_MAX_CONNS_PER_SHARD", "0"},
		{"unbounded_pool", "MP_DATABASE_MAX_CONNS_PER_SHARD", "201"},
		{"non_integer_pool", "MP_DATABASE_MAX_CONNS_PER_SHARD", "2.5"},
		{"insecure_peer", "MP_IDENTITY_URL", "http://identity:8443"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := Load(); err == nil {
				t.Fatal("invalid runtime configuration accepted")
			}
		})
	}
	t.Setenv("MP_DATABASE_MAX_CONNS_PER_SHARD", "1")
	cfg, err := Load()
	if err != nil || cfg.ShardOptions.MaxConnsPerShard != 1 {
		t.Fatal("single-connection proof configuration rejected", err)
	}
}

func TestBucketPreparationDoesNotNeedRuntimeOrDatabaseCapabilities(t *testing.T) {
	runtimeEnvironment(t)
	t.Setenv("MP_SHARD_CATALOG_FILE", "")
	t.Setenv("MP_KEYS_FILE", "/unavailable-runtime-keys.json")
	t.Setenv("MP_RECOVERY_EPOCH", "")
	t.Setenv("MP_TLS_CERT_FILE", "")
	storage, err := LoadObjectStorage()
	if err != nil || storage.S3Bucket != "media" {
		t.Fatal(storage.S3Bucket, err)
	}
	if _, err := Load(); err == nil {
		t.Fatal("runtime accepted missing capabilities")
	}
	for _, endpoint := range []string{"http://s3.example.test", "https://access:private-password@s3.example.test", "https://s3.example.test/path", "https://s3.example.test?key=private-password"} {
		t.Run(endpoint, func(t *testing.T) {
			t.Setenv("MP_S3_ENDPOINT", endpoint)
			if _, err := LoadObjectStorage(); err == nil || strings.Contains(err.Error(), "private-password") {
				t.Fatal("unsafe endpoint or credential disclosure", err)
			}
		})
	}
	t.Setenv("MP_S3_ENDPOINT", "http://127.0.0.1:12345")
	t.Setenv("MP_S3_PUBLIC_ENDPOINT", "http://localhost:12345")
	if _, err := LoadObjectStorage(); err != nil {
		t.Fatal("loopback fixture rejected", err)
	}
}
