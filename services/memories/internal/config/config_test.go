package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	security "memoryplanet/platform/securetoken"
)

func memoryConfigEnvironment(t *testing.T) {
	t.Helper()
	t.Setenv("MP_DATABASE_URL", "")
	t.Setenv("MP_SHARD_CATALOG_FILE", "/run/config/memories-shards.json")
	t.Setenv("MP_RECOVERY_EPOCH", uuid.NewString())
	t.Setenv("MP_LISTEN", "127.0.0.1:8082")
	t.Setenv("MP_DATABASE_MAX_CONNS_PER_SHARD", "")
	t.Setenv("MP_MAX_FILE_BYTES", "")
	for _, variable := range []string{"MP_IDENTITY_URL", "MP_MEDIA_URL", "MP_ARCHIVES_URL", "MP_DISCOVERY_URL", "MP_JOURNAL_URL"} {
		t.Setenv(variable, "https://127.0.0.1:18082")
	}
	ring := security.Keyring{Current: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{7}, 32)}}
	raw, err := json.Marshal(Keys{Cursor: ring, Journal: ring})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "keys.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MP_KEYS_FILE", path)
}

func TestMemoriesRequiresOneExplicitShardCatalogue(t *testing.T) {
	for _, test := range []struct {
		name, catalog, dsn, limit string
		valid                     bool
	}{
		{"catalogue", "/run/config/memories-shards.json", "", "", true},
		{"one-connection", "/run/config/memories-shards.json", "", "1", true},
		{"missing-catalogue", "", "", "", false},
		{"local-dsn-only", "", "postgresql://not-used", "", false},
		{"ambiguous", "/run/config/memories-shards.json", "postgresql://not-used", "", false},
		{"zero-limit", "/run/config/memories-shards.json", "", "0", false},
		{"invalid-limit", "/run/config/memories-shards.json", "", "many", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			memoryConfigEnvironment(t)
			t.Setenv("MP_SHARD_CATALOG_FILE", test.catalog)
			t.Setenv("MP_DATABASE_URL", test.dsn)
			t.Setenv("MP_DATABASE_MAX_CONNS_PER_SHARD", test.limit)
			cfg, err := Load()
			if (err == nil) != test.valid {
				t.Fatal("wrong configuration admission", err)
			}
			if test.valid && (cfg.ShardCatalogFile != test.catalog || cfg.DSN != "") {
				t.Fatal("catalogue selection changed")
			}
		})
	}
}
