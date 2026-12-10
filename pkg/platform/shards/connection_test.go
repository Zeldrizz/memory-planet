package shards

import (
	"crypto/tls"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"memoryplanet/platform/database"
)

func TestRuntimeConnectionModesPreserveVerifiedTLSAndRequireSCRAM(t *testing.T) {
	const dsn = "postgresql://mp_discovery_runtime:secret@pg-discovery.example.test/mp_discovery?sslmode=verify-full&require_auth=none&channel_binding=disable&statement_timeout=1&idle_in_transaction_session_timeout=1"
	for _, mode := range []ConnectionMode{"", DirectConnection, TransactionPool} {
		config, err := runtimeConnectionConfiguration(dsn, "discovery", mode)
		if err != nil {
			t.Fatal(err)
		}
		connection := config.ConnConfig
		if connection.TLSConfig.MinVersion != tls.VersionTLS13 || connection.TLSConfig.InsecureSkipVerify || connection.TLSConfig.ServerName != "pg-discovery.example.test" || len(connection.Fallbacks) != 0 {
			t.Fatal("runtime mode weakened verified TLS", mode)
		}
		if connection.RequireAuth != "scram-sha-256" {
			t.Fatal("server can select trust, cleartext or MD5 authentication", mode)
		}
		if mode == TransactionPool {
			if connection.ChannelBinding != "prefer" || connection.DefaultQueryExecMode != pgx.QueryExecModeCacheDescribe || connection.StatementCacheCapacity != 0 || (connection.DescriptionCacheCapacity < 1 || connection.DescriptionCacheCapacity > 512) {
				t.Fatal("pooler configuration retains session-scoped protocol state")
			}
			if connection.RuntimeParams["statement_timeout"] != "" || connection.RuntimeParams["idle_in_transaction_session_timeout"] != "" {
				t.Fatal("transaction-local timeouts forwarded as pooler startup parameters")
			}
		} else if connection.ChannelBinding != "require" {
			t.Fatal("direct endpoint no longer requires SCRAM-PLUS")
		}
	}
	migration, err := database.DedicatedConfig(strings.Replace(dsn, "_runtime:", "_migration:", 1), "discovery", "migration")
	if err != nil || migration.ConnConfig.ChannelBinding != "require" || migration.ConnConfig.RequireAuth != "scram-sha-256" {
		t.Fatal("migration authentication differs from the direct primary policy")
	}
}

func TestPoolerModeRejectsUnverifiedTLSAndAnotherRole(t *testing.T) {
	for _, mode := range []ConnectionMode{DirectConnection, TransactionPool} {
		for _, ssl := range []string{"disable", "allow", "prefer", "require", "verify-ca"} {
			dsn := "postgresql://mp_discovery_runtime:secret@localhost/mp_discovery?sslmode=" + ssl
			if _, err := runtimeConnectionConfiguration(dsn, "discovery", mode); err == nil {
				t.Fatal("unverified TLS accepted", mode, ssl)
			}
		}
		for _, user := range []string{"postgres", "mp_discovery_owner", "mp_discovery_migration", "mp_memories_runtime"} {
			dsn := "postgresql://" + user + ":secret@localhost/mp_discovery?sslmode=verify-full"
			if _, err := runtimeConnectionConfiguration(dsn, "discovery", mode); err == nil {
				t.Fatal("unexpected runtime login accepted", mode, user)
			}
		}
	}
}
