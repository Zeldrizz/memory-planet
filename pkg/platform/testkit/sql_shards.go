//go:build integration

package testkit

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
)

type SQLShardNode struct {
	ID           string
	RuntimeDSN   string
	MigrationDSN string
	AdminDSN     string
}

type SQLShardFixture struct {
	Epoch string
	Nodes []SQLShardNode
}

// SQLShards is selected only by the two-primary fixture. It never uses the
// application's DATABASE_URL or reads credentials from a running cluster.
func SQLShards(t *testing.T, database string) SQLShardFixture {
	t.Helper()
	path := os.Getenv("MP_TEST_SQL_SHARDS")
	if path == "" {
		t.Skip("run tools/integration/shards.py for the isolated two-primary fixture")
	}
	var databaseOwner string
	switch database {
	case "routing_core", "routing_prepared", "routing_control", "mp_discovery", "mp_discovery_events", "mp_discovery_api", "mp_discovery_jobs":
		databaseOwner = "discovery"
	case "mp_memories", "mp_memories_commands", "mp_memories_library", "mp_memories_operations",
		"mp_memories_library_reads", "mp_memories_relations", "mp_memories_social", "mp_memories_map",
		"mp_memories_projection_pages", "mp_memories_map_index", "mp_memories_attachments", "mp_memories_uploads",
		"mp_memories_materials", "mp_memories_economy", "mp_memories_actions", "mp_memories_archives",
		"mp_memories_owner_services", "mp_memories_jobs", "mp_memories_deletions", "mp_memories_requests", "mp_memories_http", "mp_memories_process", "mp_memories_replays", "mp_memories_ready":
		databaseOwner = "memories"
	case "mp_media", "mp_media_jobs", "mp_media_capacity", "mp_media_quotas", "mp_media_policy", "mp_media_workflows", "mp_media_repairs", "mp_media_inventory", "mp_media_runtime", "mp_media_process", "mp_media_codec_image", "mp_media_codec_video", "mp_media_quota_pressure", "mp_media_ready", "mp_media_binding":
		databaseOwner = "media"
	case "mp_archives", "mp_archives_runtime", "mp_archives_process":
		databaseOwner = "archives"
	case "mp_identity", "mp_identity_registration", "mp_identity_background", "mp_identity_outbox",
		"mp_identity_worker", "mp_identity_admin", "mp_identity_directory", "mp_identity_operator",
		"mp_identity_genesis", "mp_identity_genesis_reject", "mp_identity_genesis_resume", "mp_identity_api":
		databaseOwner = "identity"
	default:
		t.Fatal("unknown fixture database")
	}
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) > 65536 {
		t.Fatal("SQL shard fixture unavailable")
	}
	var manifest struct {
		Format int    `json:"format"`
		Epoch  string `json:"epoch"`
		Nodes  []struct {
			ID string `json:"id"`
		} `json:"nodes"`
	}
	if json.Unmarshal(raw, &manifest) != nil || manifest.Format != 1 || len(manifest.Nodes) != 2 {
		t.Fatal("invalid SQL shard fixture")
	}
	if id, err := uuid.Parse(manifest.Epoch); err != nil || id == uuid.Nil || id.String() != manifest.Epoch {
		t.Fatal("invalid SQL fixture epoch")
	}
	directory := filepath.Dir(path)
	out := SQLShardFixture{Epoch: manifest.Epoch}
	for index, id := range []string{"shard-a", "shard-b"} {
		if manifest.Nodes[index].ID != id {
			t.Fatal("unexpected fixture shard identity")
		}
		node := SQLShardNode{ID: id}
		for role, destination := range map[string]*string{"runtime": &node.RuntimeDSN, "migration": &node.MigrationDSN, "admin": &node.AdminDSN} {
			prefix := []string{"node-0.", "node-1."}[index]
			if databaseOwner != "discovery" {
				prefix += databaseOwner + "."
			}
			name := prefix + role + ".dsn"
			raw, err := os.ReadFile(filepath.Join(directory, name))
			if err != nil || len(raw) > 32768 {
				t.Fatal("SQL fixture credential unavailable")
			}
			endpoint, err := url.Parse(string(raw))
			if err != nil || endpoint.Scheme != "postgresql" || endpoint.Hostname() != "127.0.0.1" || endpoint.Query().Get("sslmode") != "verify-full" {
				t.Fatal("SQL fixture requires a loopback verified TLS endpoint")
			}
			endpoint.Path = "/" + database
			*destination = endpoint.String()
		}
		out.Nodes = append(out.Nodes, node)
	}
	return out
}
