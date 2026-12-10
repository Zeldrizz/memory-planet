package database

import (
	"crypto/tls"
	"strings"
	"testing"
)

func TestDedicatedConnectionPolicyReachesTheActualMigrationClient(t *testing.T) {
	config, err := DedicatedConfig("host=pg.example.test user=mp_identity_migration dbname=mp_identity password=test-only-secret sslmode=verify-full", "identity", "migration")
	if err != nil {
		t.Fatal(err)
	}
	actual := config.ConnConfig
	if actual.TLSConfig.MinVersion != tls.VersionTLS13 || actual.ChannelBinding != "require" || actual.RequireAuth != "scram-sha-256" {
		t.Fatal("migration authentication or TLS policy was not applied to pgx")
	}
}

func TestDedicatedConnectionRejectsDowngradeAndForeignCredentials(t *testing.T) {
	for _, dsn := range []string{
		"host=pg.example.test user=mp_identity_migration sslmode=disable",
		"host=pg.example.test user=mp_identity_migration sslmode=require",
		"host=pg.example.test user=mp_identity_migration sslmode=prefer",
		"host=pg.example.test user=mp_media_migration sslmode=verify-full",
		"host=pg.example.test user=mp_identity_runtime sslmode=verify-full",
		"postgresql://test-only-secret@/bad?sslmode=broken",
	} {
		_, err := DedicatedConfig(dsn, "identity", "migration")
		if err == nil || strings.Contains(err.Error(), "test-only-secret") {
			t.Fatal("unsafe endpoint accepted or credentials exposed", err)
		}
	}
}
