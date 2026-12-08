package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	security "memoryplanet/platform/securetoken"
)

func TestDatabaseSourceMustBeExplicitAndUnambiguous(t *testing.T) {
	keys := security.Keyring{Current: "fixture", Keys: map[string][]byte{"fixture": bytes.Repeat([]byte{9}, 32)}}
	raw, err := json.Marshal(Keys{CSRF: keys, Mail: keys, Journal: keys})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "keys.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MP_KEYS_FILE", path)
	t.Setenv("MP_LISTEN", "127.0.0.1:8080")
	t.Setenv("MP_PUBLIC_ORIGIN", "https://example.test")
	t.Setenv("MP_RECOVERY_EPOCH", "01d4b8ea-cdc3-4186-8271-e55c17376483")
	for _, tc := range []struct {
		dsn, catalog, limit string
		valid               bool
	}{
		{"", "", "", false}, {"local", "catalog.json", "", false}, {"local", "", "", true},
		{"", "catalog.json", "4", true}, {"", "catalog.json", "0", false}, {"", "catalog.json", "201", false},
	} {
		t.Setenv("MP_DATABASE_URL", tc.dsn)
		t.Setenv("MP_SHARD_CATALOG_FILE", tc.catalog)
		t.Setenv("MP_DATABASE_MAX_CONNS_PER_SHARD", tc.limit)
		c, err := Load()
		if (err == nil) != tc.valid {
			t.Fatal(tc, err)
		}
		if tc.valid && c.ShardOptions.MaxConnsPerShard != 4 {
			t.Fatal("implicit pool limit changed")
		}
	}
}
