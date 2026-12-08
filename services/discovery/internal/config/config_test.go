package config

import (
	"os"
	"strings"
	"testing"
)

func TestSQLModeAndConnectionBounds(t *testing.T) {
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "MP_") {
			t.Setenv(key, "")
		}
	}
	t.Setenv("MP_LISTEN", "127.0.0.1:8443")
	t.Setenv("MP_RECOVERY_EPOCH", "4adb570e-7367-4ea6-96d2-8b5a2e3a328d")
	t.Setenv("MP_IDENTITY_URL", "https://identity:8443")
	t.Setenv("MP_MEMORIES_URL", "https://memories:8443")
	for _, test := range []struct {
		name, dsn, catalog, connections string
		valid                           bool
	}{
		{"missing", "", "", "", false},
		{"ambiguous", "postgresql://db/service", "/private/catalog.json", "", false},
		{"legacy", "postgresql://db/service", "", "", true},
		{"sharded", "", "/private/catalog.json", "1", true},
		{"zero", "", "/private/catalog.json", "0", false},
		{"oversized", "", "/private/catalog.json", "201", false},
		{"non-integer", "", "/private/catalog.json", "1.5", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("MP_DATABASE_URL", test.dsn)
			t.Setenv("MP_SHARD_CATALOG_FILE", test.catalog)
			t.Setenv("MP_DATABASE_MAX_CONNS_PER_SHARD", test.connections)
			configuration, err := Load()
			if (err == nil) != test.valid {
				t.Fatalf("configuration accepted=%v, expected=%v", err == nil, test.valid)
			}
			if err == nil && test.connections == "1" && configuration.ShardOptions.MaxConnsPerShard != 1 {
				t.Fatal("connection bound ignored")
			}
		})
	}
}
