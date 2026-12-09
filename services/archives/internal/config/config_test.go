package config

import (
	"testing"

	"github.com/google/uuid"
)

func runtimeEnvironment(t *testing.T) {
	t.Helper()
	for key, value := range map[string]string{
		"MP_RECOVERY_EPOCH": uuid.NewString(), "MP_LISTEN": "127.0.0.1:8443",
		"MP_DATABASE_URL": "", "MP_SHARD_CATALOG_FILE": "/run/catalogue/archives.json",
		"MP_DATABASE_MAX_CONNS_PER_SHARD": "",
		"MP_IDENTITY_URL":                 "https://identity:8443", "MP_MEMORIES_URL": "https://memories:8443",
		"MP_MEDIA_URL": "https://media:8443",
	} {
		t.Setenv(key, value)
	}
}

func TestRuntimeRequiresCatalogueWithoutDefaultDatabase(t *testing.T) {
	runtimeEnvironment(t)
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ name, key, value string }{
		{"missing_catalogue", "MP_SHARD_CATALOG_FILE", ""},
		{"legacy_single_database", "MP_DATABASE_URL", "postgresql://runtime@localhost/archives"},
		{"nil_epoch", "MP_RECOVERY_EPOCH", "00000000-0000-0000-0000-000000000000"},
		{"non_canonical_epoch", "MP_RECOVERY_EPOCH", "BAD-EPOCH"},
		{"zero_pool", "MP_DATABASE_MAX_CONNS_PER_SHARD", "0"},
		{"unbounded_pool", "MP_DATABASE_MAX_CONNS_PER_SHARD", "201"},
		{"non_integer_pool", "MP_DATABASE_MAX_CONNS_PER_SHARD", "2.5"},
		{"insecure_identity", "MP_IDENTITY_URL", "http://identity:8443"},
		{"insecure_memories", "MP_MEMORIES_URL", "http://memories:8443"},
		{"insecure_media", "MP_MEDIA_URL", "http://media:8443"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := Load(); err == nil {
				t.Fatal("invalid Archives configuration accepted")
			}
		})
	}
	t.Setenv("MP_DATABASE_MAX_CONNS_PER_SHARD", "1")
	cfg, err := Load()
	if err != nil || cfg.ShardOptions.MaxConnsPerShard != 1 {
		t.Fatal("single-connection configuration rejected", err)
	}
}
